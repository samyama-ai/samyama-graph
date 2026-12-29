"""Unit & local HTTP SSE stream tests for ``samyama_aio.subscribe`` (#2647)."""

from __future__ import annotations

import asyncio
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

from samyama_arrow.subscribe import GraphDeltaFrame, parse_sse_frames, subscribe_deltas


def test_parse_sse_frames_decodes_snapshot_and_delta_watermarks() -> None:
    raw_lines = [
        ": keep-alive\n",
        "event: snapshot\n",
        "id: 42\n",
        'data: {"frame_type":"snapshot","mvcc_seq":42,"server_time_ms":1700000000000,"nodes_added":[{"id":1,"labels":["Train"],"properties":{"status":"on_time"}}],"nodes_updated":[],"nodes_evicted":[],"edges_added":[],"edges_updated":[],"edges_evicted":[]}\n',
        "\n",
        "event: delta\n",
        "id: 43\n",
        'data: {"frame_type":"delta","mvcc_seq":43,"from_mvcc_seq":42,"server_time_ms":1700000000100,"nodes_added":[],"nodes_updated":[{"id":1,"labels":["Train"],"properties":{"status":"delayed"}}],"nodes_evicted":[],"edges_added":[],"edges_updated":[],"edges_evicted":[]}\n',
        "\n",
    ]
    frames = list(parse_sse_frames(raw_lines))
    assert len(frames) == 2
    assert frames[0] == GraphDeltaFrame(
        frame_type="snapshot",
        mvcc_seq=42,
        from_mvcc_seq=None,
        server_time_ms=1700000000000,
        nodes_added=[{"id": 1, "labels": ["Train"], "properties": {"status": "on_time"}}],
        nodes_updated=[],
        nodes_evicted=[],
        edges_added=[],
        edges_updated=[],
        edges_evicted=[],
        rows=None,
    )
    assert frames[1].frame_type == "delta"
    assert frames[1].from_mvcc_seq == 42
    assert frames[1].mvcc_seq == 43


def test_subscribe_deltas_sends_last_event_id_and_enforces_backpressure() -> None:
    captured: dict[str, object] = {}

    class _Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            captured["path"] = self.path
            captured["last_event_id"] = self.headers.get("Last-Event-ID")
            captured["auth"] = self.headers.get("Authorization")
            captured["body"] = json.loads(self.rfile.read(length).decode("utf-8"))

            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for seq in (101, 102, 103):
                frame = {
                    "frame_type": "delta",
                    "mvcc_seq": seq,
                    "from_mvcc_seq": seq - 1,
                    "server_time_ms": 1700000000000 + seq,
                    "nodes_added": [],
                    "nodes_updated": [{"id": 7, "labels": ["Vessel"], "properties": {"seq": seq}}],
                    "nodes_evicted": [],
                    "edges_added": [],
                    "edges_updated": [],
                    "edges_evicted": [],
                }
                chunk = f"event: delta\nid: {seq}\ndata: {json.dumps(frame)}\n\n".encode("utf-8")
                self.wfile.write(chunk)
                self.wfile.flush()

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    server = HTTPServer(("127.0.0.1", 0), _Handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.handle_request, daemon=True)
    thread.start()

    async def _consume() -> list[GraphDeltaFrame]:
        out: list[GraphDeltaFrame] = []
        async for f in subscribe_deltas(
            f"http://127.0.0.1:{port}",
            query="MATCH (v:Vessel) RETURN v",
            since_mvcc_seq=100,
            frame_interval_ms=50,
            token="tok_live",
            max_queue_size=1,
        ):
            out.append(f)
        return out

    got = asyncio.run(_consume())
    server.server_close()
    assert [f.mvcc_seq for f in got] == [101, 102, 103]
    assert captured["path"] == "/api/subscribe"
    assert captured["last_event_id"] == "100"
    assert captured["auth"] == "Bearer tok_live"


def test_a_consumer_that_leaves_early_does_not_hang() -> None:
    """Leaving with a full queue used to wait for a reader that waited for room."""

    class _Endless(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            try:
                for seq in range(1, 1_000):
                    data = json.dumps({"frame_type": "delta", "mvcc_seq": seq, "server_time_ms": 0})
                    self.wfile.write(f"event: delta\nid: {seq}\ndata: {data}\n\n".encode())
                    self.wfile.flush()
            except OSError:
                pass

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            pass

    server = HTTPServer(("127.0.0.1", 0), _Endless)
    threading.Thread(target=server.serve_forever, daemon=True).start()

    async def _first() -> int:
        url = f"http://127.0.0.1:{server.server_address[1]}"
        stream = subscribe_deltas(url, node_ids=[7], max_queue_size=1)
        async for frame in stream:
            await asyncio.sleep(0.2)  # the reader fills the queue and blocks
            await stream.aclose()
            return frame.mvcc_seq
        raise AssertionError("no frame")

    result: list[int] = []
    runner = threading.Thread(target=lambda: result.append(asyncio.run(_first())), daemon=True)
    runner.start()
    runner.join(timeout=15)
    server.shutdown()
    assert result == [1], "leaving the stream hung"
