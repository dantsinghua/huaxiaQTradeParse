"""熔断许可只在所属熔断器的状态锁内发放、换代和结算。"""
from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass


@dataclass(slots=True)
class CircuitPermit:
    generation: object
    probe: bool
    _local: threading.local
    settled: bool = False

    def finish(self, callback, *args, **kwargs) -> None:
        """通过原有回调签名结算，避免覆盖同线程嵌套调用的许可。"""
        previous = getattr(self._local, 'permit', None)
        self._local.permit = self
        try:
            callback(*args, **kwargs)
        finally:
            self._local.permit = previous


class CircuitPermits:
    """普通请求共享当前代次，半开探针各持一份只能结算一次的许可。"""

    def __init__(self):
        self._generation = object()
        self._local = threading.local()

    def invalidate(self) -> None:
        self._generation = object()

    def issue(self, *, probe: bool = False) -> CircuitPermit:
        return CircuitPermit(self._generation, probe, self._local)

    def remember(self, permit: CircuitPermit) -> bool:
        if getattr(self._local, 'capturing', False):
            self._local.permit = permit
            return permit.probe
        # 布尔接口没有请求标识。同线程多次放行时按发放顺序结算，避免新探针
        # 覆盖旧请求。生产调用显式传递许可，不依赖这个兼容队列。
        queue = getattr(self._local, 'pending', None)
        if queue is None:
            queue = self._local.pending = deque()
        if queue and queue[-1][0] is permit.generation and queue[-1][1] == permit.probe:
            queue[-1][2] += 1
        else:
            queue.append([permit.generation, permit.probe, 1])
            while len(queue) > 256:
                queue.popleft()
        return permit.probe

    def capture(self, acquire) -> CircuitPermit | None:
        """保留已有放行接口的重载行为，取出本次调用自己的许可。"""
        previous = getattr(self._local, 'permit', None)
        capturing = getattr(self._local, 'capturing', False)
        self._local.permit = None
        self._local.capturing = True
        try:
            acquire()
            return self._local.permit
        finally:
            self._local.capturing = capturing
            self._local.permit = previous

    def settle(self, permit: CircuitPermit | None, *, closed: bool, owned: bool | None = None) -> bool:
        if permit is None:
            permit = getattr(self._local, 'permit', None)
            pending = getattr(self._local, 'pending', None)
            if permit is None and pending:
                slot = next((s for s in pending if owned is None or s[1] == owned), None)
                if slot is None:
                    return False
                slot[2] -= 1
                if not slot[2]:
                    pending.remove(slot)
                permit = CircuitPermit(slot[0], slot[1], self._local)
            elif permit is None:
                # 允许旧接口在闭合态直接累计普通失败，不能借此释放探针或结束熔断。
                return closed and owned is not True
        if permit.settled or permit.generation is not self._generation or permit.probe == closed:
            return False
        if owned is not None and permit.probe != owned:
            return False
        permit.settled = True
        return True
