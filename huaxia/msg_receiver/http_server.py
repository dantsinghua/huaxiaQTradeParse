"""msg_receiver 有界线程池 HTTP 服务器与 CORS 允许来源校验。"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import http.server
import os
import threading
import urllib.parse
import weakref

from huaxia.msg_receiver.common import _env_int


def _resolve_allowed_cors_origin(origin_hdr: str | None) -> str | None:
    """仅当请求 Origin 为本地回环（localhost / 127.0.0.1 / [::1]）或匹配环境变量 MSG_RECEIVER_CORS_ORIGIN 时回显该 Origin。"""
    origin = (origin_hdr or '').strip()
    if not origin or any(ch in origin for ch in ('\r', '\n', '\x00')):
        return None
    env_allowed = (os.environ.get('MSG_RECEIVER_CORS_ORIGIN') or '').strip()
    if env_allowed:
        whitelist = {item.strip() for item in env_allowed.split(',') if item.strip()}
        if origin in whitelist:
            return origin
    parts = urllib.parse.urlsplit(origin)
    if (
        parts.scheme.lower() in ('http', 'https')
        and (parts.hostname or '').lower() in ('localhost', '127.0.0.1', '::1')
        and not parts.path
        and not parts.query
        and not parts.fragment
        and parts.username is None
    ):
        return origin
    return None


class MsgReceiverHTTPServer(http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256
    request_timeout = 30
    # 仅供进程内显式装配的纯内存演示使用。不能跨进程写入部署中的接收器。
    embedded_pushers = weakref.WeakValueDictionary()

    def __init__(
        self,
        server_address,
        RequestHandlerClass,
        bind_and_activate: bool = True,
        *,
        max_workers: int | None = None,
    ):
        self._http_max_workers = (
            max(4, min(512, int(max_workers)))
            if max_workers is not None
            else _env_int('RECEIVER_HTTP_WORKERS', 64, 4, 512)
        )
        # 套接字空闲超时只约束读写，不截断正在执行的工作流。
        self.request_timeout = _env_int('RECEIVER_HTTP_IDLE_TIMEOUT_SECONDS', self.request_timeout, 1, 300)
        max_ws = _env_int('RECEIVER_MAX_WS', 32, 1, 256)
        self._http_slots = threading.BoundedSemaphore(self._http_max_workers)
        self._ws_slots = threading.BoundedSemaphore(max_ws)
        self._slot_tls = threading.local()
        self._http_pool = ThreadPoolExecutor(
            max_workers=self._http_max_workers + max_ws,
            thread_name_prefix='hx-http',
        )
        self._pool_closed = False
        try:
            super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)
        except BaseException:
            self._pool_closed = True
            self._http_pool.shutdown(wait=False)
            raise

    def transfer_to_ws(self) -> bool:
        """升级后将连接转入独立的长连接配额，归还普通请求名额。"""
        if self._slot_tls.ws:
            return True
        if not self._ws_slots.acquire(blocking=False):
            return False
        self._slot_tls.ws = True
        self._http_slots.release()
        return True

    def process_request_thread(self, request, client_address) -> None:
        self._slot_tls.ws = False
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            try:
                self.shutdown_request(request)
            finally:
                if self._slot_tls.ws:
                    self._slot_tls.ws = False
                    self._ws_slots.release()
                else:
                    self._http_slots.release()

    def process_request(self, request, client_address) -> None:
        if not self._http_slots.acquire(blocking=False):
            try:
                request.settimeout(0.05)
                request.sendall(b'HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n'
                                b'Retry-After: 1\r\nContent-Length: 0\r\n\r\n')
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            self._http_pool.submit(self.process_request_thread, request, client_address)
        except RuntimeError:
            self._http_slots.release()
            self.shutdown_request(request)

    def server_activate(self):
        super().server_activate()
        pusher = getattr(self.RequestHandlerClass, 'embedded_pusher', None)
        if pusher is not None and self.server_address[0] == '127.0.0.1':
            self.embedded_pushers[self.server_port] = pusher

    def server_close(self):
        port = getattr(self, 'server_port', None)
        if self.embedded_pushers.get(port) is getattr(self.RequestHandlerClass, 'embedded_pusher', None):
            self.embedded_pushers.pop(port, None)
        super().server_close()
        if not getattr(self, '_pool_closed', True):
            self._pool_closed = True
            try:
                self._http_pool.shutdown(wait=False, cancel_futures=True)
            except TypeError:
                self._http_pool.shutdown(wait=False)

    def finish_request(self, request, client_address) -> None:
        request.settimeout(self.request_timeout)
        super().finish_request(request, client_address)
