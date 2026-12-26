import os
import shutil
import socket
import subprocess
import tempfile
import time
import unittest
import urllib.request
from pathlib import Path

from mantisbase_sdk import AuthStore, MantisBase

ROOT = Path(__file__).resolve().parent


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def _wait(url: str, timeout: float = 30) -> None:
    start = time.time()
    while time.time() - start < timeout:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.2)
    raise TimeoutError(url)


@unittest.skipUnless(os.environ.get("MB_TEST_BIN") or os.environ.get("MB_INTEGRATION") == "1", "set MB_TEST_BIN or MB_INTEGRATION=1")
class LiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.run_dir = Path(tempfile.mkdtemp(prefix="mantis-py-"))
        bin_dir = cls.run_dir / "bin"
        bin_dir.mkdir()
        src = os.environ.get("MB_TEST_BIN")
        if not src:
            raise unittest.SkipTest("MB_TEST_BIN required for local live tests; CI downloads a release")
        dest = bin_dir / "mantisbase"
        shutil.copy(src, dest)
        dest.chmod(0o755)
        for name in ("data", "scripts", "migrations", "public"):
            (cls.run_dir / name).mkdir()
        shutil.copytree(ROOT / "scripts", cls.run_dir / "scripts", dirs_exist_ok=True)
        shutil.copytree(ROOT / "migrations", cls.run_dir / "migrations", dirs_exist_ok=True)
        env = os.environ.copy()
        env["MB_JWT_SECRET"] = "sdk-integration-test-secret-key-32b"
        subprocess.check_call(
            [str(dest), "--data-dir", str(cls.run_dir / "data"), "admins", "--add", "admin@example.com", "sdk-test-password-1"],
            env=env,
        )
        port = _free_port()
        cls.base = f"http://127.0.0.1:{port}"
        cls.proc = subprocess.Popen(
            [
                str(dest),
                "--data-dir", str(cls.run_dir / "data"),
                "--scripts-dir", str(cls.run_dir / "scripts"),
                "--migrations-dir", str(cls.run_dir / "migrations"),
                "--public-dir", str(cls.run_dir / "public"),
                "serve", "--host", "127.0.0.1", "--port", str(port), "--skip-admin-setup",
            ],
            env=env,
        )
        _wait(cls.base + "/api/v1/health")
        _wait(cls.base + "/api/v1/custom/health")

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        shutil.rmtree(cls.run_dir, ignore_errors=True)

    def test_health_crud_scripts(self):
        mb = MantisBase(self.base, auth_store=AuthStore())
        self.assertEqual(mb.health()["status"], "OK")
        mb.admins.auth_with_password("admin@example.com", "sdk-test-password-1")
        mb.schemas.create({
            "name": "posts",
            "type": "base",
            "fields": [{"name": "title", "type": "string", "required": True}],
            "rules": {
                "list": {"mode": "public", "expr": ""},
                "get": {"mode": "public", "expr": ""},
                "add": {"mode": "auth", "expr": ""},
                "update": {"mode": "auth", "expr": ""},
                "delete": {"mode": "auth", "expr": ""},
            },
        })
        rec = mb.entity("posts").create({"title": "Hi"})
        self.assertTrue(rec.get("id"))
        script = mb.send("GET", "/api/v1/custom/health", raw=True)
        self.assertEqual(script["source"], "script")
