"""仅启动本机回环实例。配置、SQLite、媒体、会话和密钥全部隔离。"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from contextlib import ExitStack, contextmanager
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HOST = "127.0.0.1"
COLLECTOR = "e2e-onebot"
ACCOUNT = "990001"
QTRADE = "e2e-qtrade"

_DSL_EXECUTOR_LOCKS = {
    "spot_bond": threading.Lock(),
    "money_market": threading.Lock(),
}
_DSL_EXECUTORS = {}


def _get_dsl_executor(domain: str):
    if domain not in _DSL_EXECUTORS:
        if str(ROOT) not in sys.path:
            sys.path.insert(0, str(ROOT))
        from huaxia.msg_receiver_service import get_or_compile_dsl_executor

        rel = "dify/huaxia-context.yml" if domain == "money_market" else "dify/huaxia-spot-bond-context.yml"
        _DSL_EXECUTORS[domain] = get_or_compile_dsl_executor((ROOT / rel).resolve(), domain=domain)
    return _DSL_EXECUTORS[domain]


class _StubDifyHTTPServer(socketserver.ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def _make_stub_dify_handler(spot_key: str, money_key: str):
    key_to_domain = {
        f"Bearer {spot_key}": ("spot_bond", "华夏现券多券上下文识别"),
        f"Bearer {money_key}": ("money_market", "华夏资金上下文识别"),
    }

    class StubDifyHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            return

        def _send_json(self, code: int, payload: dict) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _resolve_domain(self):
            auth = (self.headers.get("Authorization") or "").strip()
            return key_to_domain.get(auth)

        def do_GET(self):
            info = self._resolve_domain()
            if info is None:
                return self._send_json(401, {"code": "unauthorized", "message": "Invalid API key"})
            domain, app_name = info
            if self.path.partition("?")[0] == "/v1/info":
                return self._send_json(200, {"name": app_name, "mode": "workflow", "tags": [domain]})
            return self._send_json(404, {"code": "not_found", "message": "Not found"})

        def do_POST(self):
            info = self._resolve_domain()
            if info is None:
                return self._send_json(401, {"code": "unauthorized", "message": "Invalid API key"})
            domain, _ = info
            if self.path.partition("?")[0] != "/v1/workflows/run":
                return self._send_json(404, {"code": "not_found", "message": "Not found"})
            started = time.monotonic()
            try:
                length = int(self.headers.get("Content-Length") or "0")
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
                inputs = body.get("inputs") or {}
                msg = json.loads(inputs["message_json"])
                prev_state = json.loads(inputs.get("state_json") or "{}")
                hist = json.loads(inputs.get("history_json") or "[]")
            except (ValueError, KeyError, TypeError):
                return self._send_json(400, {"code": "invalid_param", "message": "Invalid workflow inputs"})

            with _DSL_EXECUTOR_LOCKS[domain]:
                executor = _get_dsl_executor(domain)
                if domain == "money_market":
                    result, _ = executor.execute_money_market(msg, prev_state, hist)
                else:
                    result, _ = executor.execute_spot_bond(msg, prev_state, hist)

            state_out = result.pop("state", {}) if isinstance(result, dict) else {}
            run_id = str(uuid.uuid4())
            elapsed = round(time.monotonic() - started, 4)
            return self._send_json(
                200,
                {
                    "workflow_run_id": run_id,
                    "task_id": str(uuid.uuid4()),
                    "data": {
                        "id": run_id,
                        "workflow_id": f"sandbox-{domain}-workflow",
                        "status": "succeeded",
                        "total_tokens": 0,
                        "elapsed_time": elapsed,
                        "outputs": {
                            "result_json": json.dumps(result, ensure_ascii=False),
                            "state_json": json.dumps(state_out, ensure_ascii=False),
                            "processing_status": result.get("processing_status", "ok") if isinstance(result, dict) else "ok",
                            "entity_lookup_requests_json": json.dumps(
                                (result.get("entity_lookup_requests") or []) if isinstance(result, dict) else [],
                                ensure_ascii=False,
                            ),
                            "deal_results_json": json.dumps(
                                (result.get("deal_results") or []) if isinstance(result, dict) else [],
                                ensure_ascii=False,
                            ),
                        },
                    },
                },
            )

    return StubDifyHandler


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
        self.web, self.public, self.private, self.dify_port = free_ports(web_port, public_port, 0, 0)
        self.url = f"http://{HOST}:{self.web}"
        self.dify_url = f"http://{HOST}:{self.dify_port}/v1"
        self.key = secrets.token_hex(24)
        self.qt_key = secrets.token_hex(24)
        self.ordinary_key = secrets.token_hex(24)
        self.spot_dify_key = "app-sandbox-spot-" + secrets.token_hex(12)
        self.money_dify_key = "app-sandbox-money-" + secrets.token_hex(12)
        self._dify_server = None
        self._dify_thread = None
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
            MSG_TESTER_BATCH_MODE="dify",
            MSG_TESTER_MONEY_BATCH_MODE="dify",
            MSG_TESTER_BATCH_DIFY_URL=self.dify_url,
            MSG_TESTER_BATCH_API_KEY=self.spot_dify_key,
            MSG_TESTER_MONEY_BATCH_DIFY_URL=self.dify_url,
            MSG_TESTER_MONEY_BATCH_API_KEY=self.money_dify_key,
        )

    def _start_dify_stub(self):
        if self._dify_server is not None:
            return
        handler = _make_stub_dify_handler(self.spot_dify_key, self.money_dify_key)
        old_url = self.dify_url
        try:
            srv = _StubDifyHTTPServer((HOST, self.dify_port), handler)
        except OSError:
            srv = _StubDifyHTTPServer((HOST, 0), handler)
            self.dify_port = srv.server_address[1]
            self.dify_url = f"http://{HOST}:{self.dify_port}/v1"
            for env_key in ("MSG_TESTER_BATCH_DIFY_URL", "MSG_TESTER_MONEY_BATCH_DIFY_URL"):
                if self.env.get(env_key) == old_url:
                    self.env[env_key] = self.dify_url
        thread = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        thread.start()
        self._dify_server = srv
        self._dify_thread = thread

    def close(self):
        srv = self._dify_server
        thread = self._dify_thread
        self._dify_server = None
        self._dify_thread = None
        if srv is not None:
            try:
                srv.shutdown()
            finally:
                srv.server_close()
        if thread is not None:
            thread.join(timeout=5)

    def start(self, service, *, extra=None, log_suffix=""):
        env = {**self.env, **(extra or {})}
        if service == "msg_tester_web":
            uses_stub = (
                env.get("MSG_TESTER_BATCH_DIFY_URL") == self.dify_url
                or env.get("MSG_TESTER_MONEY_BATCH_DIFY_URL") == self.dify_url
            )
            if uses_stub and self._dify_server is None:
                self._start_dify_stub()
                env = {**self.env, **(extra or {})}
            for prefix, stub_key in (
                ("MSG_TESTER_BATCH_", self.spot_dify_key),
                ("MSG_TESTER_MONEY_BATCH_", self.money_dify_key),
            ):
                if (
                    env.get(prefix + "KEY_FILE")
                    and env.get(prefix + "DIFY_URL") != self.dify_url
                    and env.get(prefix + "API_KEY") == stub_key
                ):
                    env.pop(prefix + "API_KEY", None)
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
            self._start_dify_stub()
            stack.callback(self.close)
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
