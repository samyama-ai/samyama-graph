"""`samyama mcp` as the installed package runs it, end to end (#2523).

The console script, a real snapshot, and JSON-RPC over pipes: what
`uvx samyama mcp --snapshot g.sgsnap` does. Needs the built extension. With
`SAMYAMA_BIN` naming a native binary of the same commit, its replies must be
the same bytes.
"""

import json
import os
import signal
import subprocess
import sysconfig

import pytest

samyama = pytest.importorskip("samyama")

SCRIPT = os.path.join(sysconfig.get_path("scripts"), "samyama.exe" if os.name == "nt" else "samyama")
BIN = os.environ.get("SAMYAMA_BIN")
TIMEOUT_S = 60


@pytest.fixture(scope="module")
def snapshots(tmp_path_factory):
    folder = tmp_path_factory.mktemp("mcp")
    out = {}
    for name, people in {"one": 1, "small": 2, "large": 30}.items():
        client = samyama.SamyamaClient.embedded()
        client.query(f"UNWIND range(1, {people}) AS i CREATE (:Person {{name: 'p' + toString(i)}})")
        out[name] = str(folder / f"{name}.sgsnap")
        client.export_snapshot(out[name], "default")
    return out


def request(id, method, params):
    return {"jsonrpc": "2.0", "id": id, "method": method, "params": params}


def count(id, **args):
    args["cypher"] = "MATCH (p:Person) RETURN count(p) AS n"
    return request(id, "tools/call", {"name": "graph_query_readonly", "arguments": args})


HELLO = [
    request(1, "initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "0"}}),
    {"jsonrpc": "2.0", "method": "notifications/initialized"},
]


def serve(command, args, messages):
    """Exit status, stdout and stderr of a session that sends `messages`."""
    # No native binary to fall back on: this is the extension or nothing.
    env = {k: v for k, v in os.environ.items() if k != "SAMYAMA_BIN"}
    text = "".join(json.dumps(m) + "\n" for m in messages)
    done = subprocess.run([command, "mcp", *args], input=text.encode(), capture_output=True, timeout=TIMEOUT_S, env=env)
    return done.returncode, done.stdout, done.stderr.decode()


def test_the_wheel_has_the_entry_point_and_the_script():
    assert callable(samyama._mcp_serve_stdio)
    assert os.path.exists(SCRIPT), SCRIPT


def test_initialize_list_and_call_through_the_installed_script(snapshots):
    messages = [*HELLO, request(2, "tools/list", {}), count(3)]
    code, out, err = serve(SCRIPT, ["--snapshot", snapshots["small"]], messages)
    assert code == 0, err
    # Every line is a protocol message: anything else printed to stdout would
    # break a client.
    init, tools, answer = [json.loads(line) for line in out.splitlines()]
    assert init["result"]["serverInfo"]["name"]
    assert "graph_query_readonly" in [t["name"] for t in tools["result"]["tools"]]
    assert answer["result"]["structuredContent"]["rows"] == [{"n": 2}]
    assert "2 nodes" in err


def test_two_graphs_from_one_process(snapshots):
    args = ["--snapshot", "a=" + snapshots["small"], "--snapshot", "b=" + snapshots["large"]]
    code, out, err = serve(SCRIPT, args, [count(1, graph="a"), count(2, graph="b")])
    assert code == 0, err
    rows = [json.loads(line)["result"]["structuredContent"]["rows"] for line in out.splitlines()]
    assert rows == [[{"n": 2}], [{"n": 30}]]


def test_errors_exit_as_the_native_command_does(snapshots, tmp_path):
    code, out, err = serve(SCRIPT, ["--snapshot", str(tmp_path / "none.sgsnap")], [])
    assert (code, out) == (65, b""), err
    code, out, err = serve(SCRIPT, ["--snapshot", snapshots["small"], "--snapshot", snapshots["small"]], [])
    assert (code, out) == (64, b""), err


@pytest.mark.skipif(os.name == "nt", reason="POSIX signals")
def test_ctrl_c_ends_it_while_it_waits_for_a_message(snapshots):
    proc = subprocess.Popen(
        [SCRIPT, "mcp", "--snapshot", snapshots["small"]],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    )
    try:
        proc.stdin.write(json.dumps(HELLO[0]).encode() + b"\n")
        proc.stdin.flush()
        assert proc.stdout.readline(), "it is serving"
        proc.send_signal(signal.SIGINT)
        assert proc.wait(timeout=TIMEOUT_S) == -signal.SIGINT
    finally:
        proc.kill()
        proc.communicate()


@pytest.mark.skipif(not BIN, reason="SAMYAMA_BIN names no native binary")
@pytest.mark.parametrize("mode", ["lazy", "progressive", "eager"])
def test_the_native_binary_answers_the_same(snapshots, mode):
    messages = [
        *HELLO,
        request(2, "tools/list", {}),
        request(3, "resources/list", {}),
        request(4, "prompts/list", {}),
        count(5),
        request(6, "tools/call", {"name": "graph_discover_schema", "arguments": {}}),
        request(7, "resources/read", {"uri": "samyama://default/sdk/tools.d.ts"}),
        request(8, "tools/call", {"name": "graph_query_readonly", "arguments": {"cypher": "CREATE (:X)"}}),
        request(9, "no/such", {}),
    ]
    # One node: with more, the schema's sample values come in no fixed order,
    # from the native binary too.
    args = ["--snapshot", snapshots["one"], "--tool-mode", mode]
    wheel, native = serve(SCRIPT, args, messages), serve(BIN, args, messages)
    assert wheel == native
    assert len(wheel[1].splitlines()) >= 9
