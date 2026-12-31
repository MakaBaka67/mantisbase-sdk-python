from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
import base64
import hashlib
import json
import socket
import struct
import time
import unittest

from mantisbase_sdk import AuthStore, MantisBase, parse_sse_chunk, take_sse_frames, ws_url
from mantisbase_sdk.ws import WS_GUID, RealtimeWs, WebSocketClient


class SseHandler(BaseHTTPRequestHandler):
    posted = []

    def log_message(self, *_args):
        return

    def do_GET(self):
        if not self.path.startswith("/api/v1/realtime"):
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.end_headers()
        connected = {"client_id": "rt_sse_1", "topics": ["posts"]}
        self.wfile.write(f"event: connected\ndata: {json.dumps(connected)}\n\n".encode())
        self.wfile.flush()
        change = {"action": "insert", "entity": "posts", "topic": "posts", "data": {"id": "1"}}
        time.sleep(0.05)
        self.wfile.write(f"event: change\ndata: {json.dumps(change)}\n\n".encode())
        self.wfile.flush()
        time.sleep(0.4)

    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n) or b"{}")
        SseHandler.posted.append(body)
        raw = json.dumps({"status": 200, "data": body, "error": ""}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def _ws_accept(key: str) -> str:
    return base64.b64encode(hashlib.sha1((key + WS_GUID).encode()).digest()).decode()


def _read_http(sock: socket.socket) -> str:
    buf = b""
    while b"\r\n\r\n" not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            break
        buf += chunk
    return buf.decode("latin1")


def _recv_masked(sock: socket.socket) -> str:
    hdr = sock.recv(2)
    n = hdr[1] & 0x7F
    if n == 126:
        n = struct.unpack("!H", sock.recv(2))[0]
    mask = sock.recv(4)
    payload = sock.recv(n)
    return bytes(b ^ mask[i % 4] for i, b in enumerate(payload)).decode()


def _send_text(sock: socket.socket, text: str) -> None:
    payload = text.encode()
    header = bytes([0x81, len(payload)])
    sock.sendall(header + payload)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("client closed")
        buf += chunk
    return buf


def _recv_frame(sock: socket.socket) -> tuple[int, bytes]:
    hdr = _recv_exact(sock, 2)
    n = hdr[1] & 0x7F
    if n == 126:
        n = struct.unpack("!H", _recv_exact(sock, 2))[0]
    mask = _recv_exact(sock, 4)
    payload = _recv_exact(sock, n)
    return hdr[0] & 0x0F, bytes(b ^ mask[i % 4] for i, b in enumerate(payload))


class FakeWsServer:
    """Accepts one WebSocket connection and hands it to the test."""

    def __init__(self, handshake: bool = True):
        self.listener = socket.create_server(("127.0.0.1", 0))
        self.listener.settimeout(5)
        self.port = self.listener.getsockname()[1]
        self.url = f"ws://127.0.0.1:{self.port}/api/v1/realtime/ws"
        self.conn = None
        self.accepted = Event()
        self.handshake = handshake
        self.thread = Thread(target=self._serve, daemon=True)
        self.thread.start()

    def _serve(self):
        try:
            self.conn, _ = self.listener.accept()
        except OSError:
            return
        self.conn.settimeout(5)
        req = _read_http(self.conn)
        if self.handshake:
            key = next(
                line.split(":", 1)[1].strip()
                for line in req.split("\r\n")
                if line.lower().startswith("sec-websocket-key:")
            )
            self.conn.sendall(
                (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {_ws_accept(key)}\r\n\r\n"
                ).encode()
            )
        self.accepted.set()

    def connection(self) -> socket.socket:
        if not self.accepted.wait(5):
            raise TimeoutError("no client connected")
        return self.conn

    def close(self):
        self.listener.close()
        if self.conn:
            self.conn.close()


class WebSocketKeepaliveTests(unittest.TestCase):
    def _server(self, **kwargs) -> FakeWsServer:
        server = FakeWsServer(**kwargs)
        self.addCleanup(server.close)
        return server

    def _connect(self, **kwargs):
        server = self._server()
        client = WebSocketClient(**kwargs)
        client.connect(server.url)
        self.addCleanup(client.close)
        return client, server.connection()

    def _recv_in_background(self, client):
        result = {}

        def run():
            try:
                result["value"] = client.recv()
            except Exception as err:
                result["error"] = err

        thread = Thread(target=run, daemon=True)
        thread.start()
        return thread, result

    def test_event_arrives_after_idle_longer_than_timeout(self):
        server = self._server()
        mb = MantisBase(f"http://127.0.0.1:{server.port}", auth_store=AuthStore(), timeout=0.3)
        self.addCleanup(mb.close_realtime)
        seen = []
        got = Event()

        def on_event(event):
            seen.append(event)
            got.set()

        mb.subscribe_ws("posts", on_event)
        conn = server.connection()
        time.sleep(0.8)
        _send_text(conn, json.dumps({"type": "change", "topic": "posts"}))
        self.assertTrue(got.wait(3))
        self.assertEqual(seen[0]["type"], "change")

    def test_handshake_still_times_out(self):
        server = self._server(handshake=False)
        client = WebSocketClient(timeout=0.2)
        with self.assertRaises(TimeoutError):
            client.connect(server.url)

    def test_answered_pings_keep_connection_open(self):
        client, conn = self._connect(timeout=1, ping_interval=0.1, ping_timeout=1)
        thread, result = self._recv_in_background(client)
        for _ in range(3):
            self.assertEqual(_recv_frame(conn), (0x9, b""))
            conn.sendall(bytes([0x8A, 0]))
        _send_text(conn, "hello")
        thread.join(3)
        self.assertEqual(result, {"value": "hello"})

    def test_ping_between_parts_of_a_frame(self):
        client, conn = self._connect(timeout=1, ping_interval=0.1, ping_timeout=1)
        thread, result = self._recv_in_background(client)
        conn.sendall(bytes([0x81, 5]) + b"he")
        self.assertEqual(_recv_frame(conn), (0x9, b""))
        conn.sendall(b"llo")
        thread.join(3)
        self.assertEqual(result, {"value": "hello"})

    def test_unanswered_ping_closes_connection(self):
        client, conn = self._connect(timeout=5, ping_interval=0.1, ping_timeout=0.2)
        start = time.monotonic()
        with self.assertRaises(TimeoutError):
            client.recv()
        self.assertLess(time.monotonic() - start, 3)
        self.assertEqual(_recv_frame(conn), (0x9, b""))
        self.assertEqual(conn.recv(1), b"")
        with self.assertRaises(ConnectionError):
            client.send("late")

    def test_realtime_reader_stops_when_ping_goes_unanswered(self):
        server = self._server()
        rt = RealtimeWs(server.url, timeout=5, ping_interval=0.1, ping_timeout=0.2)
        self.addCleanup(rt.close)
        rt.subscribe("posts", lambda e: None)
        rt._thread.join(3)
        self.assertFalse(rt._thread.is_alive())

    def test_close_wakes_blocked_reader(self):
        for interval in (60, None):
            with self.subTest(ping_interval=interval):
                client, conn = self._connect(timeout=5, ping_interval=interval)
                thread, result = self._recv_in_background(client)
                time.sleep(0.1)
                self.assertTrue(thread.is_alive())
                client.close()
                thread.join(2)
                self.assertFalse(thread.is_alive())
                self.assertIsInstance(result.get("error"), OSError)
                self.assertEqual(_recv_frame(conn), (0x8, b""))


class RealtimeUnitTests(unittest.TestCase):
    def test_sse_frames(self):
        frames, rest = take_sse_frames('event: connected\ndata: {"client_id":"rt_1"}\n\nevent: ping\ndata: {"t":1}\n\nleftover')
        self.assertEqual(len(frames), 2)
        self.assertEqual(frames[0][0], "connected")
        self.assertEqual(frames[0][1]["client_id"], "rt_1")
        self.assertEqual(rest, "leftover")
        event, data = parse_sse_chunk("event: change\ndata: {\"action\":\"insert\"}")
        self.assertEqual(event, "change")
        self.assertEqual(data["action"], "insert")

    def test_ws_url(self):
        self.assertEqual(ws_url("http://localhost:7070"), "ws://localhost:7070/api/v1/realtime/ws")
        self.assertIn("token=abc", ws_url("http://localhost:7070", "abc"))

    def test_stdlib_websocket_handshake_and_text(self):
        ready = Event()
        port_box = {}

        def serve():
            srv = socket.socket()
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port_box["port"] = srv.getsockname()[1]
            ready.set()
            conn, _ = srv.accept()
            req = _read_http(conn)
            key = ""
            for line in req.split("\r\n"):
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            conn.sendall(
                (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {_ws_accept(key)}\r\n\r\n"
                ).encode()
            )
            msg = _recv_masked(conn)
            self.assertIn("subscribe", msg)
            _send_text(conn, json.dumps({"type": "connected", "client_id": "rt_ws_1"}))
            time.sleep(0.2)
            conn.close()
            srv.close()

        thread = Thread(target=serve, daemon=True)
        thread.start()
        self.assertTrue(ready.wait(2))
        client = WebSocketClient(timeout=5)
        client.connect(f"ws://127.0.0.1:{port_box['port']}/api/v1/realtime/ws")
        client.send(json.dumps({"type": "subscribe", "topics": ["posts"]}))
        raw = client.recv()
        self.assertIsNotNone(raw)
        data = json.loads(raw)
        self.assertEqual(data["client_id"], "rt_ws_1")
        client.close()

    def test_client_websocket_helpers(self):
        ready = Event()
        port_box = {}
        received = []

        def serve():
            srv = socket.socket()
            srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            srv.bind(("127.0.0.1", 0))
            srv.listen(1)
            port_box["port"] = srv.getsockname()[1]
            ready.set()
            conn, _ = srv.accept()
            req = _read_http(conn)
            key = ""
            for line in req.split("\r\n"):
                if line.lower().startswith("sec-websocket-key:"):
                    key = line.split(":", 1)[1].strip()
            conn.sendall(
                (
                    "HTTP/1.1 101 Switching Protocols\r\n"
                    "Upgrade: websocket\r\n"
                    "Connection: Upgrade\r\n"
                    f"Sec-WebSocket-Accept: {_ws_accept(key)}\r\n\r\n"
                ).encode()
            )
            deadline = time.time() + 1.5
            sent = False
            conn.settimeout(0.2)
            while time.time() < deadline:
                try:
                    msg = _recv_masked(conn)
                except Exception:
                    continue
                received.append(msg)
                if not sent and "subscribe" in msg:
                    _send_text(conn, json.dumps({"type": "connected", "client_id": "rt_ws_1"}))
                    sent = True
            conn.close()
            srv.close()

        thread = Thread(target=serve, daemon=True)
        thread.start()
        self.assertTrue(ready.wait(2))
        mb = MantisBase(f"http://127.0.0.1:{port_box['port']}", auth_store=AuthStore())
        seen = []
        mb.subscribe_ws("posts", lambda e: seen.append(e))
        mb.realtime.subscribe_ws("ch:room", lambda e: seen.append(e))
        deadline = time.time() + 2
        while time.time() < deadline and not any(isinstance(e, dict) and e.get("client_id") == "rt_ws_1" for e in seen):
            time.sleep(0.05)
        self.assertTrue(any(isinstance(e, dict) and e.get("client_id") == "rt_ws_1" for e in seen))
        mb.ws_auth("tok")
        mb.ws_create_channel({"name": "room"})
        mb.ws_publish("room", {"text": "hi"})
        mb.ws_delete_channel("room")
        mb.realtime.auth_ws("tok")
        mb.realtime.create_channel_ws({"name": "room"})
        mb.realtime.publish_ws("room", {"text": "hi"})
        mb.realtime.delete_channel_ws("room")
        mb.unsubscribe_ws("posts")
        mb.entity("posts").unsubscribe_ws()
        mb.realtime.unsubscribe_ws("ch:room")
        mb.close_realtime()
        thread.join(timeout=2)

    def test_client_websocket_failure(self):
        mb = MantisBase("http://127.0.0.1:1", auth_store=AuthStore())
        with self.assertRaises(Exception):
            mb.subscribe_ws("posts", lambda e: None)
        mb.close_realtime()

    def test_live_sse_subscribe_receives_change(self):
        SseHandler.posted = []
        httpd = ThreadingHTTPServer(("127.0.0.1", 0), SseHandler)
        thread = Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        host, port = httpd.server_address
        mb = MantisBase(f"http://{host}:{port}", auth_store=AuthStore())
        seen = []
        mb.entity("posts").subscribe("*", lambda e: seen.append(e))
        deadline = time.time() + 2
        while time.time() < deadline and not any(isinstance(e, dict) and e.get("action") == "insert" for e in seen):
            time.sleep(0.05)
        self.assertTrue(any(isinstance(e, dict) and e.get("client_id") == "rt_sse_1" for e in seen))
        self.assertTrue(any(isinstance(e, dict) and e.get("action") == "insert" for e in seen))
        self.assertTrue(SseHandler.posted)
        mb.realtime.unsubscribe("posts")
        mb.unsubscribe("posts")
        mb.close_realtime()
        oneshot = []
        mb.realtime.subscribe_sse("posts", lambda event, data: oneshot.append(event), timeout=1)
        self.assertIn("connected", oneshot)
        httpd.shutdown()
        httpd.server_close()


if __name__ == "__main__":
    unittest.main()
