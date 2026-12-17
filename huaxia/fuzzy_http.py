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
_CONNECT_SLOTS = threading.BoundedSemaphore(16)


class SearchBudget:
    """一轮共用一个截止时间，只中断该轮当前连接。"""

    def __init__(self, seconds: float):
        self.deadline = time.monotonic() + seconds
        self.timer = None
        self.sock = None

    def remaining(self) -> float:
        seconds = self.deadline - time.monotonic()
        if seconds <= 0:
            raise MatchDeadline()
        return seconds

    def connect(self, conn, connect):
        # 在调用线程里等待 DNS、多地址连接与 TLS，仅待连接成功且未超时才发送请求。
        if not _CONNECT_SLOTS.acquire(timeout=self.remaining()):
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
                    if time.monotonic() >= self.deadline:
                        conn.close()
                except OSError:
                    logging.getLogger(__name__).warning('[ES_FUZZY] late connection close failed')
                finally:
                    _CONNECT_SLOTS.release()
                    ready.set()

        try:
            threading.Thread(target=establish, daemon=True, name='fuzzy-connect').start()
        except Exception:
            _CONNECT_SLOTS.release()
            raise
        if not ready.wait(self.remaining()):
            raise MatchDeadline()
        seconds = self.remaining()
        if errors:
            raise errors[0]
        self.sock = conn.sock
        self.sock.settimeout(seconds)
        # socket 超时只约束单次 I/O。即使持续返回少量字节也必须执行总时限。
        if self.timer is None:
            self.timer = threading.Timer(seconds, self._interrupt)
            self.timer.daemon = True
            self.timer.start()

    def _interrupt(self):
        sock = self.sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass  # 此时连接可能已关闭。

    def close(self):
        if self.timer is not None:
            self.timer.cancel()
        self.sock = None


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
