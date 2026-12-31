from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
import json
import time
import unittest

from mantisbase_sdk import AuthStore, MantisBase

CHANGE = {"action": "insert", "entity": "posts", "row_id": "1", "topic": "posts", "timestamp": 1, "data": {"id": "1"}}
MESSAGE = {"topic": "ch:room", "timestamp": 1, "data": {"type": "custom"}}
FRAMES = [
    ("connected", {"client_id": "rt_sse_1", "topics": ["posts", "ch:room"], "timestamp": 1}),
    ("ping", {"type": "keepalive"}),
    ("change", CHANGE),
    ("message", MESSAGE),
    ("closed", {"topic": "ch:room", "reason": "deleted"}),
    ("error", {"reason": "token_expired"}),
]


class EventsHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        return

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        for event, data in FRAMES:
            self.wfile.write(f"event: {event}\ndata: {json.dumps(data)}\n\n".encode())
        self.wfile.flush()
        self.server.release.wait(5)

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        raw = b'{"status":200,"data":{},"error":""}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class SseEventTypeTests(unittest.TestCase):
    def _client(self, url="http://127.0.0.1:1"):
        mb = MantisBase(url, auth_store=AuthStore(), timeout=5)
        self.addCleanup(mb.close_realtime)
        return mb

    def test_stream_events_carry_websocket_types(self):
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), EventsHandler)
        httpd.release = Event()
        Thread(target=httpd.serve_forever, daemon=True).start()
        self.addCleanup(httpd.server_close)
        self.addCleanup(httpd.shutdown)
        self.addCleanup(httpd.release.set)
        host, port = httpd.server_address
        mb = self._client(f"http://{host}:{port}")
        seen = []
        mb.subscribe("*", seen.append)
        deadline = time.time() + 3
        while time.time() < deadline and len(seen) < len(FRAMES):
            time.sleep(0.02)
        self.assertEqual(seen, [
            {"type": "connected", "client_id": "rt_sse_1", "topics": ["posts", "ch:room"], "timestamp": 1},
            {"type": "ping"},
            {**CHANGE, "type": "change"},
            {**MESSAGE, "type": "channel.message"},
            {"type": "channel.closed", "topic": "ch:room", "reason": "deleted"},
            {"type": "error", "reason": "token_expired", "message": "token_expired"},
        ])

    def test_connection_failure_is_typed_error(self):
        mb = self._client()
        seen = []
        mb.subscribe("posts", seen.append)
        self.assertEqual(seen[0]["type"], "error")
        self.assertTrue(seen[0]["message"])

    def test_other_events_keep_their_name_and_data(self):
        mb = self._client()
        seen = []
        mb._sse_handlers["*"] = [seen.append]
        mb._on_sse("custom", {"a": 1})
        mb._on_sse("message", "plain text")
        mb._notify_sse_disconnect("gone")
        self.assertEqual(seen, [
            {"type": "custom", "a": 1},
            {"type": "message", "data": "plain text"},
            {"type": "disconnect", "reason": "gone"},
        ])


if __name__ == "__main__":
    unittest.main()
