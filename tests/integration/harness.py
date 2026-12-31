from __future__ import annotations

import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def platform_asset(tag: str) -> str:
    system = sys.platform
    machine = platform.machine().lower()
    arm = machine in {"aarch64", "arm64"}
    if system.startswith("linux") and not arm:
        return f"mantisbase_{tag}_linux-x86_64.zip"
    if system.startswith("linux") and arm:
        return f"mantisbase_{tag}_linux-aarch64.zip"
    if system == "darwin":
        return f"mantisbase_{tag}_darwin-aarch64.zip"
    if system == "win32" and arm:
        return f"mantisbase_{tag}_windows-aarch64.zip"
    if system == "win32":
        return f"mantisbase_{tag}_windows-x86_64.zip"
    raise RuntimeError(f"unsupported platform {system}/{machine}")


def free_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def wait_ok(url: str, timeout: float = 30) -> None:
    start = time.time()
    while time.time() - start < timeout:
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.2)
    raise TimeoutError(url)


def _find_binary(root: Path) -> Path:
    names = {"mantisbase", "mantisbase.exe"}
    for path in root.rglob("*"):
        if path.is_file() and path.name in names:
            return path
    raise FileNotFoundError(f"mantisbase binary not found under {root}")


def download_release(tag: str, dest_dir: Path) -> Path:
    asset = platform_asset(tag)
    url = f"https://github.com/allankoechke/mantisbase/releases/download/{tag}/{asset}"
    zip_path = dest_dir / asset
    urllib.request.urlretrieve(url, zip_path)
    extract_dir = dest_dir / "unpacked"
    extract_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(extract_dir)
    return _find_binary(extract_dir)


class Harness:
    def __init__(self, disable_scripting: bool = False) -> None:
        self.disable_scripting = disable_scripting
        self.run_dir = Path(tempfile.mkdtemp(prefix="mantis-py-"))
        self.admin_email = "admin@example.com"
        self.admin_password = "sdk-test-password-1"
        self.base_url = ""
        self.proc: subprocess.Popen[bytes] | None = None
        self._log = None

    def start(self) -> "Harness":
        bin_dir = self.run_dir / "bin"
        bin_dir.mkdir()
        override = os.environ.get("MB_TEST_BIN")
        if override:
            dest = bin_dir / ("mantisbase.exe" if sys.platform == "win32" else "mantisbase")
            shutil.copy(override, dest)
            dest.chmod(0o755)
            binary = dest
        else:
            tag = os.environ.get("MB_TEST_VERSION") or "v0.5.0-alpha.2"
            downloaded = download_release(tag, bin_dir)
            binary = bin_dir / downloaded.name
            shutil.copy(downloaded, binary)
            binary.chmod(0o755)

        data_dir = self.run_dir / "data"
        scripts_dir = self.run_dir / "scripts"
        migrations_dir = self.run_dir / "migrations"
        public_dir = self.run_dir / "public"
        for path in (data_dir, scripts_dir, migrations_dir, public_dir):
            path.mkdir()
        shutil.copytree(ROOT / "scripts", scripts_dir, dirs_exist_ok=True)
        if not self.disable_scripting:
            shutil.copytree(ROOT / "migrations", migrations_dir, dirs_exist_ok=True)

        env = os.environ.copy()
        env["MB_JWT_SECRET"] = "sdk-integration-test-secret-key-32b"
        subprocess.check_call(
            [str(binary), "--data-dir", str(data_dir), "admins", "--add", self.admin_email, self.admin_password],
            env=env,
        )
        if not self.disable_scripting:
            subprocess.check_call(
                [
                    str(binary),
                    "--data-dir", str(data_dir),
                    "--scripts-dir", str(scripts_dir),
                    "--migrations-dir", str(migrations_dir),
                    "migrate", "apply", "--up",
                ],
                env=env,
            )
        port = free_port()
        args = [
            str(binary),
            "--data-dir", str(data_dir),
            "--scripts-dir", str(scripts_dir),
            "--migrations-dir", str(migrations_dir),
            "--public-dir", str(public_dir),
        ]
        if self.disable_scripting:
            args.append("--disable-scripting")
        args.extend(["serve", "--host", "127.0.0.1", "--port", str(port), "--skip-admin-setup"])
        self._log = open(self.run_dir / "server.log", "wb")
        self.proc = subprocess.Popen(args, env=env, stdout=self._log, stderr=self._log)
        self.base_url = f"http://127.0.0.1:{port}"
        try:
            wait_ok(self.base_url + "/api/v1/health")
            if not self.disable_scripting:
                wait_ok(self.base_url + "/api/v1/custom/health")
        except Exception:
            self.stop()
            raise
        return self

    def stop(self) -> None:
        if self.proc:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.proc.kill()
            self.proc = None
        if self._log:
            self._log.close()
            self._log = None
        shutil.rmtree(self.run_dir, ignore_errors=True)


def start_harness(disable_scripting: bool = False) -> Harness:
    harness = Harness(disable_scripting=disable_scripting)
    try:
        return harness.start()
    except Exception:
        harness.stop()
        raise
