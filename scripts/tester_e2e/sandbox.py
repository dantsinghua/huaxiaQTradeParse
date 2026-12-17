"""仅启动本机回环实例。配置、SQLite、媒体、会话和密钥全部隔离。"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HOST = "127.0.0.1"
COLLECTOR = "e2e-onebot"
ACCOUNT = "990001"
QTRADE = "e2e-qtrade"


def http(port, route, *, method="GET", body=None, headers=None, timeout=10):
    client = HTTPConnection(HOST, port, timeout=timeout)
    try:
        client.request(method, route, body=body, headers=headers or {})
        response = client.getresponse()
        raw = response.read()
        if response.getheader("Content-Type", "").startswith("application/json"):
            raw = json.loads(raw)
        return response.status, raw, response.getheader("X-Request-ID")
    finally:
        client.close()


def free_ports(*requested):
    with ExitStack() as sockets:
        ports = []
        for want in requested:
            sock = sockets.enter_context(socket.socket())
            if want and os.name == "posix":
                # 固定演示端口与 HTTPServer 使用相同的地址复用策略，允许旧连接仍在 TIME_WAIT。
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind((HOST, want))
            sock.listen(1)
            ports.append(sock.getsockname()[1])
        return ports


class Sandbox:
    def __init__(self, runtime, out, *, web_port=0, public_port=0, reorder_ms=1400):
        self.runtime, self.out = Path(runtime), Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.web, self.public, self.private = free_ports(web_port, public_port, 0)
        self.url = f"http://{HOST}:{self.web}"
        self.key = secrets.token_hex(24)
        self.qt_key = secrets.token_hex(24)
        self.ordinary_key = secrets.token_hex(24)
        self.directory = self.runtime / "tester"
        self.directory.mkdir(parents=True)
        self.env = {
            k: os.environ[k]
            for k in (
                "HOME",
                "PATH",
                "LANG",
                "LC_ALL",
                "SYSTEMROOT",
                "USERPROFILE",
                "TMP",
                "TEMP",
                "PYTHONPATH",
            )
            if k in os.environ
        }
        self.env.update(
            PYTHONUNBUFFERED="1",
            PYTHONDONTWRITEBYTECODE="1",
            PYTHONUTF8="1",
            NO_PROXY="*",
            MSG_RECEIVER_HOST=HOST,
            MSG_RECEIVER_PORT=str(self.public),
            MSG_RECEIVER_PUBLIC_ONLY="1",
            MSG_RECEIVER_LOG_DIR=str(self.runtime / "receiver-logs"),
            MSG_RECEIVER_DATA_DIR=str(self.runtime / "receiver"),
            MSG_RECEIVER_MEDIA_DIR=str(self.runtime / "media"),
            MSG_RECEIVER_API_KEY=secrets.token_hex(32),
            ENGINE_MODE="dsl",
            MSG_TESTER_HOST=HOST,
            MSG_TESTER_TRACE_POLLING="1",
            MSG_TESTER_PORT=str(self.web),
            MSG_TESTER_DATA_DIR=str(self.directory),
            MSG_TESTER_INTERNAL_PORT=str(self.private),
            MSG_TESTER_INTERNAL_KEY=secrets.token_hex(32),
            MSG_TESTER_LIVE_COLLECTORS=f"{COLLECTOR},{QTRADE}",
            MSG_TESTER_LIVE_ACCOUNTS=ACCOUNT,
            MSG_TESTER_QTRADE_SECRETS_JSON=json.dumps({QTRADE: self.qt_key}),
            COLLECTOR_API_KEYS_JSON=json.dumps({COLLECTOR: self.key, "e2e-ordinary": self.ordinary_key}),
            IM_REORDER_WINDOW_MS=str(reorder_ms),
            DEMO_STEP_DELAY_MS="120",
            MSG_TESTER_BATCH_MODE="dsl",
            MSG_TESTER_MONEY_BATCH_MODE="dsl",
        )

    def start(self, service, *, extra=None, log_suffix=""):
        env = {**self.env, **(extra or {})}
        env_file = self.runtime / (service + ".env")
        env_file.touch(exist_ok=True)
        with (self.out / f"{service}{log_suffix}.log").open("ab") as log:
            proc = subprocess.Popen(
                [sys.executable, "-m", "huaxia." + service, "--env-file", str(env_file)],
                cwd=ROOT,
                env=env,
                stdout=log,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
            )
        return proc

    @staticmethod
    def stop(proc):
        if proc and proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=45)

    def ready(self):
        until = time.monotonic() + 45
        while time.monotonic() < until:
            if self.receiver.poll() is not None or self.server.poll() is not None:
                raise RuntimeError("SERVICE_EARLY_EXIT")
            try:
                if http(self.public, "/v1/messages", method="OPTIONS", timeout=3)[0] != 204:
                    time.sleep(0.15)
                    continue
                status, state, _ = http(self.web, "/api/live/state", timeout=5)
                if status == 200 and state["enabled"]:
                    health = http(self.web, "/api/health")[1]
                    if health["receiver_http"] == 200:
                        return
            except (OSError, HTTPException):
                pass
            time.sleep(0.15)
        raise TimeoutError("SERVICE_NOT_READY")

    def restart_receiver(self):
        self.stop(self.receiver)
        self.receiver = self.start("msg_receiver_service")
        self.ready()

    @contextmanager
    def running(self):
        with ExitStack() as stack:
            self.receiver = self.start("msg_receiver_service")
            stack.callback(lambda: self.stop(self.receiver))
            self.server = self.start("msg_tester_web")
            stack.callback(lambda: self.stop(self.server))
            self.ready()
            yield self


@contextmanager
def sandbox(out, **options):
    with (
        tempfile.TemporaryDirectory(prefix="huaxia-web-e2e-") as runtime,
        Sandbox(runtime, out, **options).running() as instance,
    ):
        yield instance


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--public-port", type=int, default=0)
    parser.add_argument("--demo", action="store_true", help="启动后通过隔离上传进程发送合成消息")
    args = parser.parse_args()
    with sandbox(args.out, web_port=args.port, public_port=args.public_port) as app:
        print(app.url, app.public, flush=True)
        if args.demo:
            if __package__:
                from .uploader import invoke
            else:
                from uploader import invoke
            invoke(app, "demo")
        try:
            while app.receiver.poll() is None and app.server.poll() is None:
                time.sleep(1)
        except KeyboardInterrupt:
            pass
