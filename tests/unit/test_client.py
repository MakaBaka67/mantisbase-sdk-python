from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
import base64
import json
import time
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from mantisbase_sdk import AuthStore, ClientResponseError, FileAuthStore, MantisBase, decode_jwt, decode_ws, encode_ws, token_expires_soon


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
    force_status = 0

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
        if Handler.force_status:
            return self._json(Handler.force_status, {"status": Handler.force_status, "data": {}, "error": "no"})
        if (self.path.startswith("/api/v1/schemas") or self.path.startswith("/api/v1/sys/")) and not self.headers.get("Authorization"):
            return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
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
            auth = self.headers.get("Authorization") or ""
            if not auth or auth == "Bearer bad":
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
        if self.path.startswith("/api/v1/metrics"):
            raw = b"ok 1"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)
            return
        if self.path.startswith("/api/v1/"):
            return self._json(200, {"status": 200, "data": {"ok": True, "id": "1", "items": [], "files": [], "orgName": "Old"}, "error": ""})
        return self._json(404, {"status": 404, "data": {}, "error": "no"})

    def do_POST(self):
        Handler.last_headers = dict(self.headers)
        Handler.last_path = self.path
        Handler.last_method = "POST"
        if Handler.force_status:
            self._read()
            return self._json(Handler.force_status, {"status": Handler.force_status, "data": {}, "error": "no"})
        if (self.path.startswith("/api/v1/schemas") or (self.path.startswith("/api/v1/sys/") and "/login" not in self.path and "/refresh" not in self.path and "/setup" not in self.path)) and not self.headers.get("Authorization"):
            return self._json(401, {"status": 401, "data": {}, "error": "unauthorized"})
        raw = self._read()
        Handler.last_body = raw
        ctype = self.headers.get("Content-Type", "")
        if "multipart/form-data" in ctype:
            if self.path.startswith("/api/v1/files"):
                return self._json(201, {"status": 201, "data": {"name": "note.bin"}, "error": ""})
            return self._json(201, {"status": 201, "data": {"id": "1", "title": "t", "attachment": "a.bin"}, "error": ""})
        body = json.loads(raw or b"{}")
        if not isinstance(body, dict):
            body = {}
        if self.path.endswith("/otp/login"):
            return self._json(200, {"status": 200, "data": {"token": "otp-tok", "user": {"id": "1"}}, "error": ""})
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
        if Handler.force_status:
            self._read()
            return self._json(Handler.force_status, {"status": Handler.force_status, "data": {}, "error": "no"})
        raw = self._read()
        Handler.last_body = raw
        ctype = self.headers.get("Content-Type", "")
        if "multipart/form-data" in ctype:
            return self._json(200, {"status": 200, "data": {"id": "1", "title": "u", "attachment": "b.bin"}, "error": ""})
        body = json.loads(raw or b"{}")
        if not isinstance(body, dict):
            return self._json(200, {"status": 200, "data": body, "error": ""})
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
        if Handler.force_status:
            return self._json(Handler.force_status, {"status": Handler.force_status, "data": {}, "error": "no"})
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
        self.assertIn("/api/v1/health", self.client().api_url("/health"))

    def test_auth_store_and_jwt_helpers(self):
        store = AuthStore()
        seen = []
        store.on_change(lambda token, record: seen.append(token))
        store.save("tok", {"id": "1"})
        self.assertTrue(store.is_valid)
        store.clear()
        self.assertFalse(store.is_valid)
        self.assertEqual(seen, ["tok", ""])
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "auth.json"
            file_store = FileAuthStore(path)
            file_store.save("file-tok", {"id": "2"})
            loaded = FileAuthStore(path)
            self.assertEqual(loaded.token, "file-tok")
            loaded.clear()
            self.assertFalse(path.exists())
        payload = decode_jwt(jwt_with_exp(123))
        self.assertEqual(payload["exp"], 123)
        self.assertIsNone(decode_jwt("bad"))
        self.assertFalse(token_expires_soon("bad"))
        self.assertEqual(decode_ws(encode_ws({"type": "subscribe"})), {"type": "subscribe"})
        self.assertEqual(decode_ws("not-json"), "not-json")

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

    def test_api_key_user_filter(self):
        mb = self.client("tok")
        mb.auth("users").list_api_keys()
        self.assertEqual(Handler.last_path, "/api/v1/auth/users/api-keys")
        mb.auth("users").list_api_keys(user_id="u 1")
        self.assertEqual(Handler.last_path, "/api/v1/auth/users/api-keys?user_id=u+1")

    def test_check_rule(self):
        mb = self.client("tok")
        mb.schemas.check_rule("@auth.id != null")
        self.assertEqual((Handler.last_method, Handler.last_path), ("POST", "/api/v1/rules/check"))
        self.assertEqual(json.loads(Handler.last_body), {"expr": "@auth.id != null", "record": False})
        mb.schemas.check_rule("@record.owner == @auth.id", record=True, fields=[{"name": "owner"}], user_fields=[{"name": "email"}])
        self.assertEqual(
            json.loads(Handler.last_body),
            {
                "expr": "@record.owner == @auth.id",
                "record": True,
                "fields": [{"name": "owner"}],
                "userFields": [{"name": "email"}],
            },
        )

    def test_list_channels(self):
        self.client("tok").realtime.list_channels()
        self.assertEqual((Handler.last_method, Handler.last_path), ("GET", "/api/v1/realtime/channels"))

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

    def test_remaining_public_methods(self):
        mb = self.client("tok")
        mb.admins.login("a@b.c", "pw")
        mb.admins.auth_with_password("a@b.c", "pw")
        mb.admins.refresh()
        mb.admins.setup({"email": "a@b.c", "password": "pw"})
        mb.admins.list()
        mb.admins.get("1")
        mb.admins.create({"email": "b@c.d"})
        mb.admins.update("1", {"email": "c@d.e"})
        mb.admins.delete("1")
        mb.auth("users").methods()
        mb.auth("users").request_otp("a@b.c")
        mb.auth("users").login_with_otp("a@b.c", "123456")
        mb.auth("users").request_verification("a@b.c")
        mb.auth("users").confirm_verification("tok")
        mb.auth("users").request_password_reset("a@b.c")
        mb.auth("users").confirm_password_reset("tok", "pw")
        mb.auth("users").refresh()
        mb.auth("users").verify()
        mb.auth("users").list_api_keys()
        mb.auth("users").create_api_key({"name": "cli"})
        mb.auth("users").delete_api_key("k1")
        mb.auth("users").oauth_providers()
        mb.auth("users").oauth_accounts()
        mb.auth("users").oauth_link("google")
        mb.auth("users").oauth_unlink("google")
        mb.entity("posts").list(limit=5)
        mb.entity("posts").get_list(limit=5)
        mb.entity("posts").get_one("1")
        mb.entity("posts").get_full_list(limit=5)
        mb.entity("posts").batch_create([{"title": "a"}])
        mb.entity("posts").batch_update([{"id": "1", "title": "u"}])
        mb.entity("posts").batch_delete(["1"])
        mb.schemas.list()
        mb.schemas.get("posts")
        mb.schemas.create({"name": "posts"})
        mb.schemas.update("posts", {"has_api": True})
        mb.schemas.delete("posts")
        self.assertEqual(mb.metrics(), "ok 1")
        mb.sys.backups()
        mb.sys.create_backup()
        mb.sys.backup("b1")
        mb.sys.logs(limit=10)
        mb.sys.smtp_test({"email": "you@example.com"})
        mb.sys.check_update()
        mb.sys.apply_update()
        mb.sys.api_keys()
        mb.sys.create_api_key({"name": "k"})
        mb.sys.delete_api_key("k1")
        mb.sys.oauth_providers()
        mb.sys.create_oauth_provider({"name": "google"})
        mb.sys.patch_oauth_provider("p1", {"name": "google"})
        mb.sys.delete_oauth_provider("p1")
        mb.sys.enable_entity_oauth({"entity": "users"})
        mb.sys.disable_entity_oauth({"entity": "users"})
        mb.realtime.create_channel({"name": "room"})
        mb.realtime.publish("room", {"text": "hi"})
        mb.realtime.delete_channel("room")
        self.assertIn("/files/posts/a.bin", mb.file_url("posts", "a.bin"))
        mb.auth("users").logout()
        mb.admins.login("a@b.c", "pw")
        mb.admins.logout()
        mb.unsubscribe()
        mb.entity("posts").unsubscribe()
        mb.close_realtime()

    def test_remaining_public_methods_fail(self):
        mb = self.client("tok")
        Handler.force_status = 401
        try:
            calls = [
                lambda: mb.admins.login("a", "b"),
                lambda: mb.admins.refresh(),
                lambda: mb.admins.setup({}),
                lambda: mb.admins.list(),
                lambda: mb.admins.get("1"),
                lambda: mb.admins.create({}),
                lambda: mb.admins.update("1", {}),
                lambda: mb.admins.delete("1"),
                lambda: mb.auth("users").methods(),
                lambda: mb.auth("users").request_otp("a@b.c"),
                lambda: mb.auth("users").login_with_otp("a@b.c", "000000"),
                lambda: mb.auth("users").request_verification("a@b.c"),
                lambda: mb.auth("users").confirm_verification("tok"),
                lambda: mb.auth("users").request_password_reset("a@b.c"),
                lambda: mb.auth("users").confirm_password_reset("tok", "pw"),
                lambda: mb.auth("users").refresh(),
                lambda: mb.auth("users").list_api_keys(),
                lambda: mb.auth("users").create_api_key({}),
                lambda: mb.auth("users").delete_api_key("k1"),
                lambda: mb.auth("users").oauth_providers(),
                lambda: mb.auth("users").oauth_accounts(),
                lambda: mb.auth("users").oauth_link("google"),
                lambda: mb.auth("users").oauth_unlink("google"),
                lambda: mb.entity("posts").list(),
                lambda: mb.entity("posts").get_list(),
                lambda: mb.entity("posts").get_full_list(),
                lambda: mb.entity("posts").get_one("1"),
                lambda: mb.entity("posts").batch_create([]),
                lambda: mb.entity("posts").batch_update([]),
                lambda: mb.entity("posts").batch_delete([]),
                lambda: mb.schemas.list(),
                lambda: mb.schemas.get("posts"),
                lambda: mb.schemas.create({}),
                lambda: mb.schemas.update("posts", {}),
                lambda: mb.schemas.delete("posts"),
                lambda: mb.schemas.check_rule("@auth.id != null"),
                lambda: mb.realtime.list_channels(),
                lambda: mb.sys.backups(),
                lambda: mb.sys.create_backup(),
                lambda: mb.sys.backup("b1"),
                lambda: mb.sys.logs(),
                lambda: mb.sys.check_update(),
                lambda: mb.sys.apply_update(),
                lambda: mb.sys.api_keys(),
                lambda: mb.sys.create_api_key({}),
                lambda: mb.sys.delete_api_key("k1"),
                lambda: mb.sys.oauth_providers(),
                lambda: mb.sys.create_oauth_provider({}),
                lambda: mb.sys.patch_oauth_provider("p1", {}),
                lambda: mb.sys.delete_oauth_provider("p1"),
                lambda: mb.sys.enable_entity_oauth({}),
                lambda: mb.sys.disable_entity_oauth({}),
                lambda: mb.settings.get(),
                lambda: mb.settings.update({}),
                lambda: mb.settings.get_value("orgName"),
                lambda: mb.settings.set_value("orgName", "x"),
                lambda: mb.settings.smtp_test("you@example.com"),
                lambda: mb.realtime.create_channel({}),
                lambda: mb.realtime.publish("room", {}),
                lambda: mb.realtime.delete_channel("room"),
                lambda: mb.metrics(),
            ]
            for call in calls:
                with self.assertRaises(ClientResponseError) as ctx:
                    call()
                self.assertEqual(ctx.exception.status, 401)
        finally:
            Handler.force_status = 0


if __name__ == "__main__":
    unittest.main()
