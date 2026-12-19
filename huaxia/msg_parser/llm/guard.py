"""令牌桶限流器与三态熔断器（closed -> open -> half_open -> closed）。"""
from __future__ import annotations

import threading
import time
from typing import Callable

from huaxia.circuit_permit import CircuitPermit, CircuitPermits


class TokenBucket:
    """线程安全的平滑令牌桶。"""

    def __init__(
        self,
        rate: float,
        burst: int,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self._rate = max(0.001, float(rate))
        self._burst = max(1, int(burst))
        self._tokens = float(self._burst)
        self._clock = clock
        self._sleep = sleep
        self._last = self._clock()
        self._lock = threading.Lock()

    def _refill_locked(self, now: float) -> None:
        dt = max(0.0, now - self._last)
        if dt > 0:
            self._tokens = min(float(self._burst), self._tokens + dt * self._rate)
            self._last = now

    def acquire(self, timeout_s: float = 0.0) -> bool:
        deadline = self._clock() + max(0.0, float(timeout_s))
        while True:
            with self._lock:
                now = self._clock()
                self._refill_locked(now)
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return True
                needed = (1.0 - self._tokens) / self._rate
            rem = deadline - self._clock()
            if rem <= 0.0 or needed > rem:
                return False
            self._sleep(min(needed, rem, 0.05))


class CircuitBreaker:
    """线程安全的三态熔断器：closed / open / half_open。"""

    def __init__(
        self,
        failure_threshold: int = 5,
        open_seconds: float = 30.0,
        half_open_max: int = 1,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._threshold = max(1, int(failure_threshold))
        self._open_seconds = max(0.01, float(open_seconds))
        self._half_open_max = max(1, int(half_open_max))
        self._clock = clock
        self._state = 'closed'
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_inflight = 0
        self._lock = threading.Lock()
        self._permits = CircuitPermits()

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    def try_acquire(self) -> tuple[bool, bool]:
        """申请一次放行许可，返回 (allowed, is_probe)。"""
        permit = self.acquire_permit()
        return (True, self._permits.remember(permit)) if permit is not None else (False, False)

    def acquire_permit(self) -> CircuitPermit | None:
        with self._lock:
            if self._state == 'closed':
                return self._permits.issue()
            if self._state == 'open':
                if self._clock() - self._opened_at < self._open_seconds:
                    return None
                self._state = 'half_open'
            if self._half_open_inflight < self._half_open_max:
                self._half_open_inflight += 1
                return self._permits.issue(probe=True)
            return None

    def allow(self) -> bool:
        """兼容旧接口：只返回是否放行（需要探针归属时请用 :meth:`try_acquire`）。"""
        return self.try_acquire()[0]

    def would_reject(self) -> bool:
        """非消耗式快速判定：开路窗口内或半开探针已满时返回 True；不改变状态、不占用探针名额。"""
        with self._lock:
            if self._state == 'closed':
                return False
            if self._state == 'open':
                return (self._clock() - self._opened_at) < self._open_seconds
            return self._half_open_inflight >= self._half_open_max

    def release_probe(self, owned: bool = True, *, permit: CircuitPermit | None = None) -> None:
        """半开探针因超时/信号量失败提前退出时归还名额，防止永久锁死。

        ``owned=False`` 为空操作：非探针调用绝不能归还（清掉）其他调用持有的探针名额。
        """
        if not owned:
            return
        with self._lock:
            if self._state == 'half_open' and self._permits.settle(permit, closed=False, owned=True):
                self._half_open_inflight -= 1

    def record_success(self, *, permit: CircuitPermit | None = None) -> None:
        with self._lock:
            if not self._permits.settle(permit, closed=self._state == 'closed'):
                return
            if self._state == 'half_open':
                self._permits.invalidate()
            self._state = 'closed'
            self._failures = 0
            self._half_open_inflight = 0

    def record_failure(self, probe_owned: bool | None = None, *, permit: CircuitPermit | None = None) -> None:
        """探针失败立即重开熔断窗口，过期或已结算的请求不能改动本轮状态。"""
        with self._lock:
            if not self._permits.settle(permit, closed=self._state == 'closed', owned=probe_owned):
                return
            if self._state == 'closed':
                self._failures += 1
            if self._state == 'half_open' or self._failures >= self._threshold:
                self._permits.invalidate()
                self._state = 'open'
                self._opened_at = self._clock()
                self._half_open_inflight = 0
