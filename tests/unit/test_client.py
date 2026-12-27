from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
import base64
import json
import time
import unittest

from mantisbase_sdk import AuthStore, ClientResponseError, MantisBase, token_expires_soon


def jwt_with_exp(exp: int) -> str:
    def b64(obj):
        raw = json.dumps(obj, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()

    return f"{b64({'alg': 'none'})}.{b64({'exp': exp})}.sig"


class Handler(BaseHTTPRequestHandler):
    last_headers = {}
    last_path = ""
    last_method = ""
    last_body = b""
    login_token = ""

    def log_message(self, *_args):
        return

    def _read(self):
        n = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(n) if n else b""

    def do_GET(self):
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        Handler.last_method = "GET"
        if self.path.startswith("/api/v1/health"):
            return self._json(200, {"status": "OK"})
        if self.path.startswith("/api/v1/custom/health"):
            return self._json(200, {"status": "ok", "source": "script"})
        if self.path.startswith("/api/v1/entities/posts/missing"):
            return self._json(404, {"status": 404, "data": {}, "error": "missing"})
        if self.path.startswith("/api/v1/files/posts/missing"):
            return self._json(404, {"status": 404, "data": {}, "error": "missing"})
        if self.path.startswith("/api/v1/files/posts/a.bin") or self.path.startswith("/api/v1/files/@scripts/note.bin"):
            raw = b"\x00\x01png-bytes"
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        if self.path == "/api/v1/files" or self.path.startswith("/api/v1/files?"):
            return self._json(200, {"status": 200, "data": {"files": []}, "error": ""})
        if self.path.startswith("/api/v1/auth/verify"):
            if self.headers.get("Authorization") != "Bearer tok":
                return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
            return self._json(200, {"status": 200, "data": {"status": "OK"}, "error": ""})
        if self.path.startswith("/api/v1/auth/users/verify-email?"):
            html = b"<html>ok</html>"
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)
            return
        if self.path.startswith("/api/v1/sys/settings/config"):
            auth = self.headers.get("Authorization") or ""
            if not auth:
                return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
            if auth == "Bearer user":
                return self._json(403, {"status": 403, "data": {}, "error": "forbidden"})
            if self.headers.get("X-Lock") == "1":
                return self._json(503, {"status": 503, "data": {}, "error": "locked"})
            return self._json(200, {"status": 200, "data": {"orgName": "Old", "smtp": {"password": "********"}}, "error": ""})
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
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        Handler.last_method = "POST"
        raw = self._read()
        Handler.last_body = raw
        ctype = self.headers.get("Content-Type", "")
        if "multipart/form-data" in ctype:
            if self.path.startswith("/api/v1/files"):
                return self._json(201, {"status": 201, "data": {"name": "note.bin"}, "error": ""})
            return self._json(201, {"status": 201, "data": {"id": "1", "title": "t", "attachment": "a.bin"}, "error": ""})
        body = json.loads(raw or b"{}")
        if self.path.endswith("/login"):
            if body.get("password") != "pw":
                return self._json(401, {"status": 401, "data": {}, "error": "bad"})
            token = Handler.login_token or "tok"
            return self._json(200, {"status": 200, "data": {"token": token, "user": {"id": "1"}}, "error": ""})
        if self.path.endswith("/refresh"):
            return self._json(200, {"status": 200, "data": {"token": "fresh", "user": {"id": "1"}}, "error": ""})
        if "/entities/posts" in self.path:
            return self._json(201, {"status": 201, "data": {"id": "1", **body}, "error": ""})
        if self.path.startswith("/api/v1/sys/settings/smtp/test"):
            return self._json(200, {"status": 200, "data": {"ok": True}, "error": ""})
        return self._json(200, {"status": 200, "data": {}, "error": ""})

    def do_PATCH(self):
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        Handler.last_method = "PATCH"
        raw = self._read()
        Handler.last_body = raw
        ctype = self.headers.get("Content-Type", "")
        if "multipart/form-data" in ctype:
            return self._json(200, {"status": 200, "data": {"id": "1", "title": "u", "attachment": "b.bin"}, "error": ""})
        body = json.loads(raw or b"{}")
        if self.path.startswith("/api/v1/sys/settings/config"):
            auth = self.headers.get("Authorization") or ""
            if not auth:
                return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
            if auth == "Bearer user":
                return self._json(403, {"status": 403, "data": {}, "error": "forbidden"})
            if self.headers.get("X-Lock") == "1" or body.get("_lock"):
                return self._json(503, {"status": 503, "data": {}, "error": "locked"})
            return self._json(200, {"status": 200, "data": {"orgName": body.get("orgName", "Old"), **body}, "error": ""})
        return self._json(200, {"status": 200, "data": {"id": "1", **body}, "error": ""})

    def do_DELETE(self):
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        Handler.last_method = "DELETE"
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

    def test_auth_url_helpers_and_get_confirm(self):
        mb = self.client()
        oauth = mb.auth("users").oauth_authorize_url("google", "https://app.example/cb")
        self.assertIn("redirect_uri=", oauth)
        self.assertIn("password-reset?token=tok", mb.auth("users").password_reset_url("tok"))
        html = mb.auth("users").confirm_verification_from_link("tok")
        self.assertIn("ok", html)
        self.assertIn("token=tok", Handler.last_path)

    def test_settings_get_patch_and_keys(self):
        mb = self.client("tok")
        cfg = mb.settings.get()
        self.assertEqual(cfg["orgName"], "Old")
        self.assertEqual(cfg["smtp"]["password"], "********")
        self.assertEqual(mb.settings.get_value("orgName"), "Old")
        updated = mb.settings.set_value("orgName", "Acme")
        self.assertEqual(updated["orgName"], "Acme")
        mb.settings.update({"orgName": "Acme"})
        mb.settings.smtp_test("you@example.com")
        self.assertEqual(mb.sys.settings()["orgName"], "Old")
        mb.sys.patch_settings({"orgName": "Acme"})

    def test_settings_auth_failures(self):
        with self.assertRaises(ClientResponseError) as ctx:
            self.client().settings.get()
        self.assertEqual(ctx.exception.status, 401)
        with self.assertRaises(ClientResponseError) as ctx:
            self.client("user").settings.get()
        self.assertEqual(ctx.exception.status, 403)
        mb = self.client("tok")
        with self.assertRaises(ClientResponseError) as ctx:
            mb.send("PATCH", "/sys/settings/config", body={"_lock": True})
        self.assertEqual(ctx.exception.status, 503)

    def test_file_helpers_and_multipart(self):
        mb = self.client("tok")
        self.assertEqual(mb.files.url("posts", "a.bin"), f"{self.base}/api/v1/files/posts/a.bin")
        body = mb.files.get("posts", "a.bin")
        self.assertEqual(body, b"\x00\x01png-bytes")
        mb.files.patch_rules("posts", "a.bin", {"get": {"mode": "auth"}})
        mb.files.list_custom()
        mb.files.upload_custom("note.bin", b"\x00hi", "application/octet-stream")
        self.assertIn(b"note.bin", Handler.last_body)
        custom = mb.files.get_custom("note.bin")
        self.assertEqual(custom, b"\x00\x01png-bytes")
        mb.files.patch_custom("note.bin", {"get": {"mode": "public"}})
        mb.files.delete_custom("note.bin")
        created = mb.entity("posts").create({"title": "t"}, files={"attachment": ("a.bin", b"\x00\x01", "application/octet-stream")})
        self.assertEqual(created["attachment"], "a.bin")
        self.assertIn(b'filename="a.bin"', Handler.last_body)
        updated = mb.entity("posts").update("1", {"title": "u"}, files={"attachment": ("b.bin", b"\x02", "application/octet-stream")})
        self.assertEqual(updated["attachment"], "b.bin")
        with self.assertRaises(ClientResponseError) as ctx:
            mb.files.get("posts", "missing")
        self.assertEqual(ctx.exception.status, 404)

    def test_auto_refresh_expiring_token(self):
        Handler.login_token = jwt_with_exp(int(time.time()) + 5)
        try:
            self.assertTrue(token_expires_soon(Handler.login_token))
            mb = self.client()
            mb.auth("users").login("a@b.c", "pw")
            mb.entity("posts").get_list(limit=10)
            self.assertEqual(mb.auth_store.token, "fresh")
            self.assertEqual(Handler.last_headers.get("Authorization"), "Bearer fresh")
        finally:
            Handler.login_token = ""


if __name__ == "__main__":
    unittest.main()
