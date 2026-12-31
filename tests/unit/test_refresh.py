from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Barrier, Event, Lock, Thread, get_ident
from unittest import mock
import base64
import json
import time
import unittest

from mantisbase_sdk import AuthStore, ClientResponseError, MantisBase, token_expires_soon

CALLERS = 5


def _jwt(exp, n=0):
    def b64(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).rstrip(b"=").decode()

    return f"{b64({'alg': 'none'})}.{b64({'exp': int(exp), 'n': n})}.sig"


class RotatingHandler(BaseHTTPRequestHandler):
    """Revokes the previous token on each refresh, like the real server."""

    def log_message(self, *_args):
        return

    def _reply(self, status, data=None, error=""):
        raw = json.dumps({"status": status, "data": data or {}, "error": error}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _handle(self):
        srv = self.server
        body = json.loads(self.rfile.read(int(self.headers.get("Content-Length") or 0)) or b"{}")
        token = (self.headers.get("Authorization") or "").removeprefix("Bearer ")
        if self.path.endswith("/refresh"):
            with srv.lock:
                srv.refreshes.append(self.path)
                accepted = token == srv.token and not srv.reject
                if accepted:
                    srv.token = _jwt(time.time() + 3600, len(srv.refreshes))
                issued = srv.token
            srv.refreshing.set()
            srv.release.wait(5)
            if not accepted:
                return self._reply(401, error="Valid token required to refresh")
            return self._reply(200, {"token": issued, "user": {"id": "1"}})
        srv.requests.append({"token": token, "body": body})
        if body.get("token", token) != srv.token:
            return self._reply(401, error="revoked")
        return self._reply(200, {"ok": True})

    do_GET = do_POST = _handle


class ConcurrentRefreshTests(unittest.TestCase):
    def setUp(self):
        srv = self.srv = ThreadingHTTPServer(("127.0.0.1", 0), RotatingHandler)
        srv.lock, srv.refreshing, srv.release = Lock(), Event(), Event()
        srv.refreshes, srv.requests, srv.reject = [], [], False
        srv.token = _jwt(time.time() + 5)
        Thread(target=srv.serve_forever, args=(0.02,), daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        self.addCleanup(srv.release.set)
        host, port = srv.server_address
        self.mb = MantisBase(f"http://{host}:{port}", auth_store=AuthStore(), timeout=10)
        self.mb.auth_store.save(srv.token, {"id": "1"})
        self.mb.remember_auth("user", "users")

    def _call(self):
        return self.mb.send("GET", "/entities/posts")

    def _run_together(self):
        """Start every caller and hold the refresh until each has seen the expiring token."""
        barrier = Barrier(CALLERS + 1, timeout=5)
        seen = set()

        def check(token):
            result = token_expires_soon(token)
            if result and get_ident() not in seen:
                seen.add(get_ident())
                barrier.wait()
            return result

        with mock.patch("mantisbase_sdk.client.token_expires_soon", check):
            with ThreadPoolExecutor(CALLERS) as pool:
                futures = [pool.submit(self._call) for _ in range(CALLERS)]
                barrier.wait()
                self.srv.release.set()
                return [f.result(10) for f in futures]

    def test_concurrent_requests_share_one_refresh(self):
        self.assertEqual(self._run_together(), [{"ok": True}] * CALLERS)
        self.assertEqual(self.srv.refreshes, ["/api/v1/auth/users/refresh"])
        self.assertEqual(self.mb.auth_store.token, self.srv.token)
        self.assertEqual([r["token"] for r in self.srv.requests], [self.srv.token] * CALLERS)

    def test_failed_refresh_releases_the_lock(self):
        self.srv.release.set()
        self.srv.reject = True
        with self.assertRaises(ClientResponseError):
            self._call()
        self.srv.reject = False
        with ThreadPoolExecutor(1) as pool:
            self.assertEqual(pool.submit(self._call).result(5), {"ok": True})
        self.assertEqual(len(self.srv.refreshes), 2)

    def test_auto_refresh_waits_for_manual_refresh(self):
        for service in (self.mb.auth("users"), self.mb.admins):
            with self.subTest(service=type(service).__name__):
                self.srv.refreshes.clear()
                self.srv.refreshing.clear()
                self.srv.release.clear()
                self.srv.token = _jwt(time.time() + 5)
                self.mb.auth_store.save(self.srv.token)
                with ThreadPoolExecutor(2) as pool:
                    manual = pool.submit(service.refresh)
                    self.assertTrue(self.srv.refreshing.wait(5))
                    auto = pool.submit(self._call)
                    time.sleep(0.1)
                    self.srv.release.set()
                    self.assertEqual(manual.result(5)["token"], self.srv.token)
                    self.assertEqual(auto.result(5), {"ok": True})
                self.assertEqual(len(self.srv.refreshes), 1)

    def test_listener_can_refresh_again(self):
        self.srv.release.set()
        calls = []

        def listener(_token, _record):
            if not calls:
                calls.append(1)
                self.mb.auth("users").refresh()

        self.mb.auth_store.on_change(listener)
        worker = Thread(target=self._call, daemon=True)
        worker.start()
        worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(len(self.srv.refreshes), 2)

    def test_sse_topic_sync_sends_refreshed_token(self):
        self.srv.release.set()
        self.mb._sse_client_id = "rt_sse_1"
        self.mb._sync_sse_topics()
        self.assertEqual(len(self.srv.refreshes), 1)
        self.assertEqual(self.srv.requests[0]["body"]["token"], self.srv.token)


if __name__ == "__main__":
    unittest.main()
