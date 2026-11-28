"""Tiện ích chạy tracker và các peer thành các TIẾN TRÌNH riêng (dùng cho test tích hợp và benchmark)."""
import os
import re
import socket
import subprocess
import sys
import time
import urllib.request

from src.common.config import Settings
from src.common.tls import client_context

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Cluster:
    def __init__(self, workdir, trackers=1, tls_dir=None, **env):
        """trackers: số tracker nhân bản; tls_dir: thư mục chứng chỉ (bật TLS hai chiều)."""
        self.workdir = str(workdir)
        self.tracker_ports = [free_port() for _ in range(trackers)]
        scheme = "https" if tls_dir else "http"
        self.tracker_urls = [f"{scheme}://127.0.0.1:{p}" for p in self.tracker_ports]
        self.tracker_port, self.tracker_url = self.tracker_ports[0], self.tracker_urls[0]
        self.log_dir = os.path.join(self.workdir, "logs")
        tls_env = {}
        self._ssl = None
        if tls_dir:
            tls_env = {"TLS_ENABLED": "1", "TLS_CA": os.path.join(tls_dir, "ca.crt"),
                       "TLS_CERT": os.path.join(tls_dir, "node.crt"), "TLS_KEY": os.path.join(tls_dir, "node.key")}
            self._ssl = client_context(Settings(tls_enabled=True, tls_ca=tls_env["TLS_CA"],
                                                tls_cert=tls_env["TLS_CERT"], tls_key=tls_env["TLS_KEY"]))
        self.env = {
            **os.environ,
            **tls_env,
            "PYTHONUNBUFFERED": "1",
            "TRACKER_URL": ",".join(self.tracker_urls),
            "DATA_DIR": os.path.join(self.workdir, "data"),
            "LOG_DIR": self.log_dir,
            "JOIN_KEY": "test-join-key",
            "TRACKER_SECRET": "test-secret",
            "CHUNK_SIZE": str(64 * 1024),
            "HEARTBEAT_INTERVAL": "1",
            "PEER_TIMEOUT": "3",
            "PEER_COOLDOWN": "1",
            "PEER_REFRESH_INTERVAL": "1",
            "STALL_TIMEOUT": "20",
            "REQUEST_TIMEOUT": "5",
            **{k: str(v) for k, v in env.items()},
        }
        self.procs = {}

    def _spawn(self, name, args):
        out = open(os.path.join(self.workdir, f"{name}.out"), "ab")
        proc = subprocess.Popen([sys.executable, "-m", *args], cwd=ROOT, env=self.env,
                                stdout=out, stderr=subprocess.STDOUT)
        self.procs[name] = proc
        return proc

    @staticmethod
    def tracker_name(i):
        return "tracker" if i == 0 else f"tracker{i + 1}"

    def start_tracker(self, i=0):
        name = self.tracker_name(i)
        proc = self._spawn(name, ["src.tracker.server", "--port", str(self.tracker_ports[i]), "--node-id", name])
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                urllib.request.urlopen(self.tracker_urls[i] + "/api/health", timeout=1, context=self._ssl).read()
                return proc
            except OSError:
                time.sleep(0.1)
        raise RuntimeError(f"{name} did not start")

    def start_peer(self, peer_id, *cmd, extra=()):
        return self._spawn(peer_id, ["src.peer.main", "--peer-id", peer_id, *extra, *cmd])

    def log(self, name):
        path = os.path.join(self.log_dir, f"{name}.log")
        return open(path, encoding="utf-8").read() if os.path.isfile(path) else ""

    def count(self, name, pattern):
        return len(re.findall(pattern, self.log(name)))

    def wait_for(self, name, pattern, timeout=30, times=1):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.count(name, pattern) >= times:
                return True
            proc = self.procs.get(name)
            if proc and proc.poll() is not None and self.count(name, pattern) < times:
                break
            time.sleep(0.1)
        raise AssertionError(f"{name}: '{pattern}' not seen {times}x\n--- log ---\n{self.log(name)[-3000:]}")

    def kill(self, name):
        proc = self.procs.pop(name)
        proc.kill()
        proc.wait(10)

    def stop_all(self):
        for name in list(self.procs):
            self.kill(name)
