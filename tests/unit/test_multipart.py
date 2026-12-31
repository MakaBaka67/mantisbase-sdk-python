from email.parser import BytesParser
from email.policy import HTTP
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
import unittest

from mantisbase_sdk import AuthStore, MantisBase

FILES = {"attachment": ("a.txt", b"hello", "text/plain")}

CASES = [
    ("text", "héllo", "héllo"),
    ("text", "", ""),
    ("text", '{"pre": "encoded"}', '{"pre": "encoded"}'),
    ("number", 0, "0"),
    ("number", -42, "-42"),
    ("number", 1.5, "1.5"),
    ("flag", True, "true"),
    ("flag", False, "false"),
    ("meta", {"a": [1, None, True]}, '{"a": [1, null, true]}'),
    ("meta", {}, "{}"),
    ("meta", ["x", 2], '["x", 2]'),
    ("meta", [], "[]"),
    ("meta", ("x", 2), '["x", 2]'),
    ("when", "2026-01-02T03:04:05Z", "2026-01-02T03:04:05Z"),
    ("empty", None, ""),
]


class CaptureHandler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        return

    def _capture(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        head = f"Content-Type: {self.headers['Content-Type']}\r\n\r\n".encode()
        parts = {}
        for part in BytesParser(policy=HTTP).parsebytes(head + body).iter_parts():
            parts[part.get_param("name", header="content-disposition")] = part.get_payload(decode=True)
        self.server.seen.append((self.command, self.path, parts))
        raw = b'{"status":200,"data":{},"error":""}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    do_POST = do_PATCH = _capture


class MultipartEncodingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = ThreadingHTTPServer(("127.0.0.1", 0), CaptureHandler)
        cls.srv.seen = []
        Thread(target=cls.srv.serve_forever, args=(0.02,), daemon=True).start()
        host, port = cls.srv.server_address
        cls.posts = MantisBase(f"http://{host}:{port}", auth_store=AuthStore()).entity("posts")

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def _check(self, send, method, path):
        for name, value, expected in CASES:
            with self.subTest(value=value):
                send({name: value})
                parts = {name: expected.encode(), "attachment": b"hello"}
                self.assertEqual(self.srv.seen[-1], (method, path, parts))

    def test_create(self):
        self._check(lambda body: self.posts.create(body, files=FILES), "POST", "/api/v1/entities/posts")

    def test_update(self):
        self._check(lambda body: self.posts.update("1", body, files=FILES), "PATCH", "/api/v1/entities/posts/1")


if __name__ == "__main__":
    unittest.main()
