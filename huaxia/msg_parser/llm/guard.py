"""令牌桶限流器与三态熔断器（closed -> open -> half_open -> closed）。"""
from __future__ import annotations

import threading
import time
from typing import Callable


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

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    def allow(self) -> bool:
        with self._lock:
            now = self._clock()
            if self._state == 'closed':
                return True
            if self._state == 'open':
                if (now - self._opened_at) >= self._open_seconds:
                    self._state = 'half_open'
                    self._half_open_inflight = 1
                    return True
                return False
            # half_open
            if self._half_open_inflight < self._half_open_max:
                self._half_open_inflight += 1
                return True
            return False

    def release_probe(self) -> None:
        """半开探针因超时/信号量失败提前退出时归还名额，防止永久锁死。"""
        with self._lock:
            if self._state == 'half_open' and self._half_open_inflight > 0:
                self._half_open_inflight -= 1

    def record_success(self) -> None:
        with self._lock:
            self._state = 'closed'
            self._failures = 0
            self._half_open_inflight = 0

    def record_failure(self) -> None:
        with self._lock:
            now = self._clock()
            if self._state == 'half_open':
                self._state = 'open'
                self._opened_at = now
                self._half_open_inflight = 0
                return
            self._failures += 1
            if self._failures >= self._threshold:
                self._state = 'open'
                self._opened_at = now
                self._half_open_inflight = 0
