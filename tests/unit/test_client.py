from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
import json
import unittest

from mantisbase_sdk import AuthStore, ClientResponseError, MantisBase


class Handler(BaseHTTPRequestHandler):
    last_headers = {}
    last_path = ""

    def log_message(self, *_args):
        return

    def _read(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def do_GET(self):
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        if self.path.startswith("/api/v1/health"):
            return self._json(200, {"status": "OK"})
        if self.path.startswith("/api/v1/custom/health"):
            return self._json(200, {"status": "ok", "source": "script"})
        if self.path.startswith("/api/v1/entities/posts/missing"):
            return self._json(404, {"status": 404, "data": {}, "error": "missing"})
        if self.path.startswith("/api/v1/auth/verify"):
            if self.headers.get("Authorization") != "Bearer tok":
                return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
            return self._json(200, {"status": 200, "data": {"status": "OK"}, "error": ""})
        if self.path.startswith("/api/v1/entities/posts"):
            return self._json(
                200,
                {
                    "status": 200,
                    "data": {"items": [], "items_count": 0, "limit": 10, "has_more": False, "cursor": None},
                    "error": "",
                },
            )
        return self._json(404, {"status": 404, "data": {}, "error": "no"})

    def do_POST(self):
        body = json.loads(self._read() or b"{}")
        if self.path.endswith("/login"):
            if body.get("password") != "pw":
                return self._json(401, {"status": 401, "data": {}, "error": "bad"})
            return self._json(200, {"status": 200, "data": {"token": "tok", "user": {"id": "1"}}, "error": ""})
        if "/entities/posts" in self.path:
            return self._json(201, {"status": 201, "data": {"id": "1", **body}, "error": ""})
        return self._json(200, {"status": 200, "data": {}, "error": ""})

    def do_PATCH(self):
        body = json.loads(self._read() or b"{}")
        return self._json(200, {"status": 200, "data": {"id": "1", **body}, "error": ""})

    def do_DELETE(self):
        if "missing" in self.path:
            return self._json(404, {"status": 404, "data": {}, "error": "missing"})
        return self._json(200, {"status": 200, "data": {}, "error": ""})

    def _json(self, status, payload):
        raw = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


class ClientTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = HTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = Thread(target=cls.httpd.serve_forever, daemon=True)
        cls.thread.start()
        host, port = cls.httpd.server_address
        cls.base = f"http://{host}:{port}"

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()

    def client(self, token=""):
        store = AuthStore()
        if token:
            store.save(token, {"id": "1"})
        return MantisBase(self.base, auth_store=store)

    def test_health_raw(self):
        self.assertEqual(self.client().health()["status"], "OK")

    def test_unwrap_and_bearer(self):
        mb = self.client("tok")
        page = mb.entity("posts").get_list(limit=10, filter={"status": "published"})
        self.assertEqual(page["items_count"], 0)
        self.assertEqual(Handler.last_headers.get("Authorization"), "Bearer tok")
        self.assertIn("filter=", Handler.last_path)

    def test_login_and_401(self):
        mb = self.client()
        data = mb.auth("users").auth_with_password("a@b.c", "pw")
        self.assertEqual(data["token"], "tok")
        self.assertEqual(mb.auth_store.token, "tok")
        with self.assertRaises(ClientResponseError) as ctx:
            mb.auth("users").login("a@b.c", "nope")
        self.assertEqual(ctx.exception.status, 401)

    def test_crud_and_404(self):
        mb = self.client("tok")
        created = mb.entity("posts").create({"title": "t"})
        self.assertEqual(created["id"], "1")
        mb.entity("posts").update("1", {"title": "u"})
        mb.entity("posts").delete("1")
        with self.assertRaises(ClientResponseError) as ctx:
            mb.entity("posts").get_one("missing")
        self.assertEqual(ctx.exception.status, 404)

    def test_send_raw_script(self):
        body = self.client().send("GET", "/api/v1/custom/health", raw=True)
        self.assertEqual(body["source"], "script")

    def test_verify_requires_token(self):
        with self.assertRaises(ClientResponseError):
            self.client().auth().verify()
        self.client("tok").auth().verify()


if __name__ == "__main__":
    unittest.main()
