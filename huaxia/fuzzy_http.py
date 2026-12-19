"""模糊匹配专用的 urllib 总时限与线程局部 HTTP/1.1 Keep-Alive 连接复用。"""

from __future__ import annotations

import http.client
import io
import logging
import os
import socket
import ssl
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import urllib.response
import weakref

from huaxia.fuzzy_errors import MatchDeadline


# getaddrinfo 无单次超时参数。系统解析器卡住时，等待中的连接任务不能无限积累。
# ES 直连与测试台转发各自独立连接槽池，防止一方拥堵拖死另一方。
_CONNECT_POOLS: dict[str, threading.BoundedSemaphore] = {
    'es': threading.BoundedSemaphore(16),
    'gateway': threading.BoundedSemaphore(16),
}
_CONNECT_SLOTS = _CONNECT_POOLS['es']

_STALE_CONN_ERRORS = (
    http.client.RemoteDisconnected,
    http.client.BadStatusLine,
    http.client.CannotSendRequest,
    http.client.ResponseNotReady,
    BrokenPipeError,
    ConnectionResetError,
    ConnectionAbortedError,
)
_MAX_POOLED_CONNS_PER_THREAD = 8
_MAX_ERROR_DRAIN_BYTES = 65536


def _safe_close_conn(conn) -> None:
    try:
        conn.close()
    except OSError:
        logging.getLogger(__name__).warning('[ES_FUZZY] late connection close failed')


class ThreadResourceCache:
    """线程退出时注销并关闭空闲资源，显式关闭后不再复用其他线程的旧缓存。"""

    def __init__(self, lock, live: set, limit: int):
        self._lock = lock
        self._live = live
        self._idle = {}
        self._limit = limit
        # 只持有缓存内容和注册表。回调不能引用线程局部对象本身或所属客户端。
        weakref.finalize(self, self._drain, lock, live, self._idle)

    @staticmethod
    def _drain(lock, live, idle):
        with lock:
            resources = live.intersection(idle.values())
            live.difference_update(resources)
            idle.clear()
        for resource in resources:
            _safe_close_conn(resource)

    def clear(self):
        self._drain(self._lock, self._live, self._idle)

    def get(self, key, *, take=False):
        with self._lock:
            item = self._idle.pop(key, None) if take else self._idle.get(key)
            return item if item in self._live else None

    def put(self, key, item):
        with self._lock:
            if item not in self._live:
                # close() 与请求完成并发，旧请求不能把已注销的连接重新放回缓存。
                retired = item
            else:
                retired = self._idle.pop(key, None)
                if len(self._idle) >= self._limit:
                    retired = self._idle.pop(next(iter(self._idle)))
                self._idle[key] = item
                if retired is item or retired not in self._live:
                    return
                self._live.remove(retired)
        _safe_close_conn(retired)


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

    @property
    def timed_out(self) -> bool:
        with self._lock:
            return self._timed_out

    def remaining(self) -> float:
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise MatchDeadline()
        return seconds

    def attach(self, conn) -> None:
        """为已建立的 Keep-Alive 连接绑定本轮剩余截止时间与中断定时器（零线程创建）。"""
        seconds = self.remaining()
        with self._lock:
            if self._closed or self._timed_out or time.monotonic() >= self.deadline:
                raise MatchDeadline()
            self.sock = conn.sock
            if self.sock is not None:
                self.sock.settimeout(seconds)
            if self.timer is None:
                self.timer = threading.Timer(seconds, self._interrupt)
                self.timer.daemon = True
                self.timer.start()

    def detach(self, conn=None) -> None:
        """单次请求完成后解绑底层 socket，避免定时器误关闭已归还连接池的健康连接。"""
        with self._lock:
            if conn is None or self.sock is conn.sock:
                self.sock = None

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
    """线程局部 HTTP/1.1 Keep-Alive 连接复用处理器，同时支持 SearchBudget 总时限中断。"""

    handler_order = 400

    def __init__(self, context=None):
        # 替代 build_opener 自动安装的 HTTPSHandler。纯 HTTP 不应为每个查询线程加载 CA。
        urllib.request.AbstractHTTPHandler.__init__(self)
        self.context = context
        self._default_ssl_context = None
        self._local = threading.local()
        self._lock = threading.Lock()
        self._live_conns: set[http.client.HTTPConnection] = set()

    def _ssl_context(self):
        if self.context is not None:
            return self.context
        with self._lock:
            if self._default_ssl_context is None:
                ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None
                self._default_ssl_context = ssl.create_default_context(cafile=ca_file)
            return self._default_ssl_context

    def _thread_pool(self) -> ThreadResourceCache:
        pool = getattr(self._local, 'conns', None)
        if pool is None:
            pool = ThreadResourceCache(self._lock, self._live_conns, _MAX_POOLED_CONNS_PER_THREAD)
            self._local.conns = pool
        return pool

    def _acquire_conn(
        self,
        key: tuple[str, str, int],
        secure: bool,
        timeout,
        budget: SearchBudget | None,
    ) -> tuple[http.client.HTTPConnection, bool]:
        pool = self._thread_pool()
        existing = pool.get(key, take=True)
        if existing is not None:
            if existing.sock is not None:
                return existing, True
            self._untrack_and_close(existing)

        _, host, port = key
        eff_timeout = budget.remaining() if budget is not None else timeout
        if secure:
            conn = http.client.HTTPSConnection(host, port, timeout=eff_timeout, context=self._ssl_context())
        else:
            conn = http.client.HTTPConnection(host, port, timeout=eff_timeout)
        with self._lock:
            self._live_conns.add(conn)
        return conn, False

    def _release_conn(self, key: tuple[str, str, int], conn: http.client.HTTPConnection) -> None:
        if conn.sock is None:
            self._untrack_and_close(conn)
            return
        self._thread_pool().put(key, conn)

    def _untrack_and_close(self, conn: http.client.HTTPConnection | None) -> None:
        if conn is None:
            return
        with self._lock:
            self._live_conns.discard(conn)
        _safe_close_conn(conn)

    def close(self) -> None:
        """关闭本处理器在所有线程上持有的 Keep-Alive 连接。"""
        with self._lock:
            conns = list(self._live_conns)
            self._live_conns.clear()
        pool = getattr(self._local, 'conns', None)
        if pool is not None:
            pool.clear()
        for conn in conns:
            _safe_close_conn(conn)

    def http_open(self, req):
        budget = getattr(req, 'search_budget', None)
        parsed = urllib.parse.urlsplit(req.full_url)
        scheme = (parsed.scheme or req.type or 'http').lower()
        secure = scheme == 'https'
        host = parsed.hostname
        if not host:
            raise urllib.error.URLError('missing host')
        port = parsed.port or (443 if secure else 80)
        target = (parsed.path or '/') + (f'?{parsed.query}' if parsed.query else '')
        key = (scheme, host, port)
        method = req.get_method()
        raw_data = req.data
        replayable = raw_data is None or isinstance(raw_data, (bytes, bytearray, memoryview))
        if isinstance(raw_data, (bytearray, memoryview)):
            raw_data = bytes(raw_data)
        req_timeout = getattr(req, 'timeout', socket._GLOBAL_DEFAULT_TIMEOUT)
        if req_timeout is None:
            req_timeout = socket._GLOBAL_DEFAULT_TIMEOUT

        headers: dict[str, str] = {}
        for k, v in req.unredirected_hdrs.items():
            headers[k] = v
        for k, v in req.headers.items():
            headers[k] = v
        for k in list(headers):
            if k.lower() == 'connection':
                del headers[k]
        headers['Connection'] = 'keep-alive'

        for attempt in range(2):
            conn, reused = self._acquire_conn(key, secure, req_timeout, budget)
            attached = False
            try:
                if budget is not None:
                    if reused or conn.sock is not None:
                        budget.attach(conn)
                    else:
                        budget.connect(conn, conn.connect)
                    attached = True
                else:
                    conn.timeout = req_timeout
                    if conn.sock is not None and req_timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:
                        conn.sock.settimeout(req_timeout)

                conn.request(method, target, body=raw_data, headers=headers)
                resp = conn.getresponse()
                status = resp.status
                reason = resp.reason
                resp_headers = resp.headers

                if method == 'HEAD':
                    body_bytes = resp.read()
                    close_after = resp.will_close
                elif status >= 300:
                    cl_raw = resp_headers.get('Content-Length')
                    try:
                        cl = int(cl_raw) if cl_raw is not None else None
                    except ValueError:
                        cl = None
                    if cl is not None and 0 <= cl <= _MAX_ERROR_DRAIN_BYTES and not resp.will_close:
                        body_bytes = resp.read()
                        close_after = resp.will_close
                    else:
                        body_bytes = resp.read(_MAX_ERROR_DRAIN_BYTES)
                        close_after = True
                else:
                    body_bytes = resp.read()
                    close_after = resp.will_close

                if budget is not None and attached:
                    budget.detach(conn)
                    attached = False

                if close_after or conn.sock is None:
                    self._untrack_and_close(conn)
                else:
                    self._release_conn(key, conn)

                out = urllib.response.addinfourl(
                    io.BytesIO(body_bytes), resp_headers, req.get_full_url(), code=status
                )
                out.msg = reason
                return out
            except MatchDeadline:
                if budget is not None and attached:
                    budget.detach(conn)
                self._untrack_and_close(conn)
                raise
            except _STALE_CONN_ERRORS as exc:
                if budget is not None and attached:
                    budget.detach(conn)
                self._untrack_and_close(conn)
                if budget is not None:
                    if budget.timed_out:
                        raise MatchDeadline() from exc
                    budget.remaining()
                if reused and replayable and attempt == 0:
                    continue
                if isinstance(exc, (http.client.HTTPException, ConnectionError)):
                    raise
                raise urllib.error.URLError(exc) from exc
            except (TimeoutError, http.client.HTTPException, ConnectionError) as exc:
                if budget is not None and attached:
                    budget.detach(conn)
                self._untrack_and_close(conn)
                if budget is not None and budget.timed_out:
                    raise MatchDeadline() from exc
                raise
            except OSError as exc:
                if budget is not None and attached:
                    budget.detach(conn)
                self._untrack_and_close(conn)
                if budget is not None and budget.timed_out:
                    raise MatchDeadline() from exc
                raise urllib.error.URLError(exc) from exc
            except BaseException:
                if budget is not None and attached:
                    budget.detach(conn)
                self._untrack_and_close(conn)
                raise

    https_open = http_open


class SearchRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, *args):
        # 转发会重建 Request，丢失本次截止时间。只阻止模糊匹配的重定向。
        if getattr(req, 'search_budget', None) is not None:
            return None
        return super().redirect_request(req, *args)
