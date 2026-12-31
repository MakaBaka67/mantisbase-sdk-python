from __future__ import annotations

import base64
import hashlib
import json
import os
import socket
import ssl
import struct
import threading
import time
from typing import Any, Callable
from urllib.parse import urlparse

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
PING_INTERVAL = 20.0
PING_TIMEOUT = 20.0
RECONNECT_DELAY = 0.5
RECONNECT_MAX_DELAY = 8.0


def ws_url(base_url: str, token: str | None = None) -> str:
    http = base_url.rstrip("/")
    if http.startswith("https://"):
        ws = "wss://" + http[len("https://") :]
    elif http.startswith("http://"):
        ws = "ws://" + http[len("http://") :]
    else:
        ws = http
    url = f"{ws}/api/v1/realtime/ws"
    return f"{url}?token={token}" if token else url


def encode_ws(message: dict[str, Any]) -> str:
    return json.dumps(message, separators=(",", ":"))


def decode_ws(raw: Any) -> Any:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", errors="replace")
    if not isinstance(raw, str):
        return raw
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def _accept_key(key: str) -> str:
    digest = hashlib.sha1((key + WS_GUID).encode()).digest()
    return base64.b64encode(digest).decode()


def _close_details(payload: bytes) -> tuple[int | None, str]:
    if len(payload) < 2:
        return None, ""
    code = struct.unpack("!H", payload[:2])[0]
    return code, payload[2:].decode("utf-8", errors="replace")


def _close_socket(sock: socket.socket) -> None:
    # shutdown() wakes a reader blocked in another thread; close() alone does not on Linux.
    # The base method is used so an SSLSocket keeps its TLS state until it is closed.
    try:
        socket.socket.shutdown(sock, socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


class WebSocketClient:
    """Minimal WebSocket client.

    ``timeout`` bounds connecting and the handshake. Afterwards ``recv()`` waits for data
    and sends a ping frame after ``ping_interval`` seconds of silence. If nothing arrives
    within ``ping_timeout`` seconds of that ping, the connection is closed and ``recv()``
    raises ``TimeoutError``. Set ``ping_interval`` to ``None`` to wait indefinitely.
    """

    def __init__(
        self,
        timeout: float = 30,
        ping_interval: float | None = PING_INTERVAL,
        ping_timeout: float = PING_TIMEOUT,
    ) -> None:
        self.timeout = timeout
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self._sock: socket.socket | None = None
        self._pending = b""
        self._lock = threading.Lock()
        self.close_code: int | None = None
        self.close_reason = ""

    def connect(self, url: str, headers: dict[str, str] | None = None) -> None:
        parsed = urlparse(url)
        host = parsed.hostname or "127.0.0.1"
        port = parsed.port or (443 if parsed.scheme == "wss" else 80)
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"
        sock = socket.create_connection((host, port), timeout=self.timeout)
        if parsed.scheme == "wss":
            ctx = ssl.create_default_context()
            sock = ctx.wrap_socket(sock, server_hostname=host)
        key = base64.b64encode(os.urandom(16)).decode()
        lines = [
            f"GET {path} HTTP/1.1",
            f"Host: {host}",
            "Upgrade: websocket",
            "Connection: Upgrade",
            f"Sec-WebSocket-Key: {key}",
            "Sec-WebSocket-Version: 13",
        ]
        for name, value in (headers or {}).items():
            lines.append(f"{name}: {value}")
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode())
        buf = b""
        while b"\r\n\r\n" not in buf:
            try:
                chunk = sock.recv(4096)
            except OSError:
                sock.close()
                raise
            if not chunk:
                sock.close()
                raise ConnectionError("websocket handshake closed")
            buf += chunk
        header, _rest = buf.split(b"\r\n\r\n", 1)
        status = header.split(b"\r\n", 1)[0].decode("latin1")
        if " 101 " not in f" {status} ":
            sock.close()
            raise ConnectionError(f"websocket upgrade failed: {status}")
        accept = ""
        for line in header.decode("latin1").split("\r\n")[1:]:
            if line.lower().startswith("sec-websocket-accept:"):
                accept = line.split(":", 1)[1].strip()
        if accept != _accept_key(key):
            sock.close()
            raise ConnectionError("websocket accept mismatch")
        sock.settimeout(self.ping_interval or None)
        self._sock = sock
        if _rest:
            self._pending = _rest
        else:
            self._pending = b""

    def send(self, text: str) -> None:
        self._send_frame(0x1, text.encode())

    def recv(self) -> str | None:
        while True:
            opcode, payload = self._recv_frame()
            if opcode == 0x8:
                self.close_code, self.close_reason = _close_details(payload)
                try:
                    self._send_frame(0x8, payload)
                except OSError:
                    pass
                return None
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0xA:
                continue
            if opcode in (0x1, 0x2):
                return payload.decode("utf-8", errors="replace")

    def close(self) -> None:
        sock = self._sock
        if not sock:
            return
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        finally:
            self._sock = None
            _close_socket(sock)

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        sock = self._sock
        if not sock:
            raise ConnectionError("websocket is closed")
        mask = os.urandom(4)
        header = bytearray()
        header.append(0x80 | opcode)
        n = len(payload)
        if n < 126:
            header.append(0x80 | n)
        elif n < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", n))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", n))
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        with self._lock:
            sock.sendall(bytes(header) + mask + masked)

    def _read_exact(self, n: int) -> bytes:
        sock = self._sock
        if not sock:
            raise ConnectionError("websocket is closed")
        buf = self._pending
        while len(buf) < n:
            chunk = self._recv_some(sock, max(4096, n - len(buf)))
            if not chunk:
                raise ConnectionError("websocket closed")
            buf += chunk
        data, self._pending = buf[:n], buf[n:]
        return data

    def _recv_some(self, sock: socket.socket, size: int) -> bytes:
        if not self.ping_interval:
            return sock.recv(size)
        chunk = self._recv_within(sock, size, self.ping_interval)
        if chunk is not None:
            return chunk
        self._send_frame(0x9, b"")
        # Any data after the ping, including the pong, shows the peer is alive.
        chunk = self._recv_within(sock, size, self.ping_timeout)
        if chunk is not None:
            return chunk
        if self._sock is sock:
            self._sock = None
        _close_socket(sock)
        raise TimeoutError("websocket ping timed out")

    def _recv_within(self, sock: socket.socket, size: int, wait: float) -> bytes | None:
        # Waiting inside recv() lets close() interrupt the reader from another thread.
        sock.settimeout(wait)
        try:
            return sock.recv(size)
        except TimeoutError:
            if self._sock is not sock:
                raise ConnectionError("websocket is closed") from None
            return None

    def _recv_frame(self) -> tuple[int, bytes]:
        hdr = self._read_exact(2)
        opcode = hdr[0] & 0x0F
        masked = bool(hdr[1] & 0x80)
        n = hdr[1] & 0x7F
        if n == 126:
            n = struct.unpack("!H", self._read_exact(2))[0]
        elif n == 127:
            n = struct.unpack("!Q", self._read_exact(8))[0]
        mask = self._read_exact(4) if masked else b""
        payload = self._read_exact(n)
        if masked:
            payload = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        return opcode, payload


class RealtimeWs:
    def __init__(
        self,
        url: str,
        token: str | None = None,
        timeout: float = 30,
        ping_interval: float | None = PING_INTERVAL,
        ping_timeout: float = PING_TIMEOUT,
        reconnect_delay: float = RECONNECT_DELAY,
        reconnect_max_delay: float = RECONNECT_MAX_DELAY,
    ) -> None:
        self.url = url
        self.token = token
        self.timeout = timeout
        self.ping_interval = ping_interval
        self.ping_timeout = ping_timeout
        self.reconnect_delay = reconnect_delay
        self.reconnect_max_delay = reconnect_max_delay
        self.client_id = ""
        self._handlers: dict[str, list[Callable[[Any], None]]] = {}
        self._pending: list[str] = []
        self._ws: WebSocketClient | None = None
        self._thread: threading.Thread | None = None
        self._open = threading.Event()
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._lock = threading.Lock()

    def subscribe(self, topic: str, cb: Callable[[Any], None]) -> Callable[[], None]:
        self._handlers.setdefault(topic, []).append(cb)
        self.ensure()
        self.sync_topics()
        return lambda: self.unsubscribe(topic, cb)

    def unsubscribe(self, topic: str | None = None, cb: Callable[[Any], None] | None = None) -> None:
        if not topic:
            self._handlers.clear()
        elif cb and topic in self._handlers:
            self._handlers[topic] = [h for h in self._handlers[topic] if h is not cb]
        else:
            self._handlers.pop(topic, None)
        self.sync_topics()

    def auth(self, token: str) -> None:
        self._send({"type": "auth", "token": token})

    def create_channel(self, body: dict[str, Any]) -> None:
        msg = {"type": "channel.create", **body}
        self._send(msg)

    def publish(self, name: str, data: Any) -> None:
        topic = name if name.startswith("ch:") else f"ch:{name}"
        self._send({"type": "channel.publish", "topic": topic, "data": data})

    def delete_channel(self, name: str) -> None:
        topic = name if name.startswith("ch:") else f"ch:{name}"
        self._send({"type": "channel.delete", "topic": topic})

    def ensure(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                if self._ws is None:
                    self._wake.set()
                return
            self._stop.clear()
            self._open.clear()
            self._connect()
            self._thread = threading.Thread(target=self._loop, daemon=True)
            self._thread.start()

    def close(self) -> None:
        self._stop.set()
        self._wake.set()
        with self._lock:
            ws = self._ws
            self._ws = None
            self.client_id = ""
            self._pending = []
        if ws:
            ws.close()
        thread = self._thread
        if thread and thread is not threading.current_thread():
            thread.join(timeout=self.timeout + 1)
        self._thread = None

    def sync_topics(self) -> None:
        if not self._ws:
            return
        topics = [t for t in self._handlers if t != "*"]
        self._send({"type": "subscribe", "topics": topics, "token": self.token or None})

    def _connect(self) -> None:
        ws = WebSocketClient(timeout=self.timeout, ping_interval=self.ping_interval, ping_timeout=self.ping_timeout)
        headers = {}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        ws.connect(self.url, headers)
        self._ws = ws
        self._open.set()
        pending, self._pending = self._pending, []
        for raw in pending:
            ws.send(raw)
        self.sync_topics()

    def _send(self, message: dict[str, Any]) -> None:
        raw = encode_ws({k: v for k, v in message.items() if v is not None})
        ws = self._ws
        if ws:
            ws.send(raw)
        else:
            self._pending.append(raw)

    def _loop(self) -> None:
        delay = self.reconnect_delay
        while not self._stop.is_set():
            ws = self._ws
            if not ws:
                return
            code = None
            reason = "connection closed"
            try:
                while not self._stop.is_set():
                    raw = ws.recv()
                    if raw is None:
                        code = ws.close_code
                        reason = ws.close_reason or reason
                        break
                    delay = self.reconnect_delay
                    self._on_message(decode_ws(raw))
            except Exception as err:
                reason = str(err) or reason
            self._drop(ws)
            if self._stop.is_set():
                return
            self._notify_disconnect(code, reason)
            while not self._stop.is_set():
                if self._wait_reconnect(delay):
                    return
                try:
                    with self._lock:
                        if self._stop.is_set():
                            return
                        self._connect()
                    break
                except Exception:
                    delay = min(delay * 2, self.reconnect_max_delay)

    def _wait_reconnect(self, delay: float) -> bool:
        deadline = time.monotonic() + delay
        while True:
            if self._stop.is_set():
                return True
            if self._wake.is_set():
                self._wake.clear()
                return False
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self._stop.wait(min(0.05, remaining))

    def _drop(self, ws: WebSocketClient) -> None:
        with self._lock:
            if self._ws is ws:
                self._ws = None
                self.client_id = ""
        ws.close()

    def _notify_disconnect(self, code: int | None, reason: str) -> None:
        event: dict[str, Any] = {"type": "disconnect", "reason": reason}
        if code is not None:
            event["code"] = code
        self._on_message(event)

    def _on_message(self, data: Any) -> None:
        rec = data if isinstance(data, dict) else {}
        if rec.get("type") == "connected":
            self.client_id = str(rec.get("client_id") or "")
        self._dispatch("*", data)
        for topic in list(self._handlers):
            self._dispatch(topic, data)
        if rec.get("entity"):
            self._dispatch(str(rec["entity"]), data)
        if rec.get("topic"):
            self._dispatch(str(rec["topic"]), data)

    def _dispatch(self, topic: str, data: Any) -> None:
        for cb in list(self._handlers.get(topic) or []):
            cb(data)
