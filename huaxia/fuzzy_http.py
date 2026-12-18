"""模糊匹配专用的 urllib 总时限。普通 ES 同步与其他测试台请求不启用。"""

from __future__ import annotations

import http.client
import logging
import socket
import threading
import time
import urllib.request

from huaxia.fuzzy_errors import MatchDeadline


# getaddrinfo 无单次超时参数。系统解析器卡住时，等待中的连接任务不能无限积累。
# ES 直连与测试台转发各自独立连接槽池，防止一方拥堵拖死另一方。
_CONNECT_POOLS: dict[str, threading.BoundedSemaphore] = {
    'es': threading.BoundedSemaphore(16),
    'gateway': threading.BoundedSemaphore(16),
}
_CONNECT_SLOTS = _CONNECT_POOLS['es']


def _safe_close_conn(conn) -> None:
    try:
        conn.close()
    except OSError:
        logging.getLogger(__name__).warning('[ES_FUZZY] late connection close failed')


class SearchBudget:
    """一轮共用一个截止时间，只中断该轮当前连接。"""

    def __init__(self, seconds: float, *, pool: str = 'es'):
        self.deadline = time.monotonic() + seconds
        self._pool = _CONNECT_POOLS.get(pool, _CONNECT_SLOTS)
        self._lock = threading.Lock()
        self._closed = False
        self._timed_out = False
        self.timer = None
        self.sock = None

    def remaining(self) -> float:
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise MatchDeadline()
        return seconds

    def connect(self, conn, connect):
        # 在调用线程里等待 DNS、多地址连接与 TLS，仅待连接成功且未超时才发送请求。
        if not self._pool.acquire(timeout=self.remaining()):
            raise MatchDeadline()
        ready = threading.Event()
        errors = []

        def establish():
            try:
                connect()
            except Exception as exc:
                errors.append(exc)
            finally:
                try:
                    with self._lock:
                        closed = self._closed
                    if closed or time.monotonic() >= self.deadline:
                        _safe_close_conn(conn)
                finally:
                    self._pool.release()
                    ready.set()

        try:
            threading.Thread(target=establish, daemon=True, name='fuzzy-connect').start()
        except Exception:
            self._pool.release()
            raise
        if not ready.wait(self.remaining()):
            raise MatchDeadline()
        try:
            seconds = self.remaining()
        except MatchDeadline:
            # 恰好在 ready 返回与超时检查之间跨过截止时间：立刻关闭已建好的底层 socket 防止泄漏。
            _safe_close_conn(conn)
            raise
        if errors:
            _safe_close_conn(conn)
            raise errors[0]
        with self._lock:
            if self._closed or self._timed_out or time.monotonic() >= self.deadline:
                _safe_close_conn(conn)
                raise MatchDeadline()
            self.sock = conn.sock
            if self.sock is not None:
                self.sock.settimeout(seconds)
            # socket 超时只约束单次 I/O。即使持续返回少量字节也必须执行总时限。
            if self.timer is None:
                self.timer = threading.Timer(seconds, self._interrupt)
                self.timer.daemon = True
                self.timer.start()

    def _interrupt(self):
        with self._lock:
            self._timed_out = True
            sock = self.sock
        if sock is not None:
            try:
                # 必须直接调用底层 socket.socket.shutdown，避免 SSLSocket.shutdown() 跨线程置空 _sslobj 导致密文泄漏或 ValueError
                socket.socket.shutdown(sock, socket.SHUT_RDWR)
            except (OSError, TypeError, ValueError):
                pass  # 此时连接可能已关闭。

    def close(self):
        with self._lock:
            self._closed = True
            timer = self.timer
            self.timer = None
            self.sock = None
        if timer is not None:
            timer.cancel()


class SearchHandler(urllib.request.HTTPSHandler):
    """仅接管带预算的请求，其他请求仍由原来的 urllib 处理器处理。"""

    handler_order = 400

    def __init__(self, context=None):
        # 替代 build_opener 自动安装的 HTTPSHandler。纯 HTTP 不应为每个查询线程加载 CA。
        urllib.request.AbstractHTTPHandler.__init__(self)
        self.context = context

    def http_open(self, req):
        budget = getattr(req, 'search_budget', None)
        secure = req.type == 'https'
        base = http.client.HTTPSConnection if secure else http.client.HTTPConnection
        options = {'context': self.context} if secure else {}
        if budget is None:
            return self.do_open(base, req, **options) if secure else None

        class Connection(base):
            def connect(self):
                budget.connect(self, super().connect)

        return self.do_open(Connection, req, **options)

    https_open = http_open


class SearchRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, *args):
        # 转发会重建 Request，丢失本次截止时间。只阻止模糊匹配的重定向。
        if getattr(req, 'search_budget', None) is not None:
            return None
        return super().redirect_request(req, *args)
