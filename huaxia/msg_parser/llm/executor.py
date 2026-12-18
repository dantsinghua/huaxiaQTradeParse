"""并行原子流程编排执行器（Deadline / FlowCall / FlowResult / FlowExecutor）。"""
from __future__ import annotations

import concurrent.futures
import dataclasses
import socket
import threading
import time
from typing import Any, Callable, Mapping

from ..config import FlowConfig, ParserConfig
from .client import DifyFlowClient, is_transient
from .flows import parse_output
from .guard import CircuitBreaker


class Deadline:
    """单消息总时限预算控制器。"""

    def __init__(self, budget_ms: int, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._budget_s = max(0.0, float(budget_ms) / 1000.0)
        self._clock = clock
        self._start = self._clock()

    def remaining_s(self, reserve_s: float = 0.0) -> float:
        elapsed = max(0.0, self._clock() - self._start)
        return max(0.0, self._budget_s - elapsed - float(reserve_s))

    def expired(self, reserve_s: float = 0.0) -> bool:
        return self.remaining_s(reserve_s) <= 0.0


@dataclasses.dataclass
class FlowCall:
    flow: str
    segment_id: str
    inputs: dict[str, Any]
    files: list[dict[str, Any]] | None = None
    timeout_ms: int | None = None


@dataclasses.dataclass
class FlowResult:
    flow: str
    segment_id: str
    status: str
    output: dict[str, Any] | None = None
    run_id: str | None = None
    latency_ms: float = 0.0
    attempts: int = 0
    error_code: str | None = None
    raw_text: str | None = None

    def to_call_record_dict(self) -> dict[str, Any]:
        return {
            'flow': self.flow,
            'segment_id': self.segment_id,
            'status': self.status,
            'latency_ms': round(float(self.latency_ms), 3),
            'attempts': int(self.attempts),
            'run_id': self.run_id,
            'error_code': self.error_code,
        }


class FlowExecutor:
    """支持全局信号量、分流程信号量、独立熔断器、临时错误退避重试及单消息总时限的并发执行器。"""

    def __init__(
        self,
        config: ParserConfig,
        clients: Mapping[str, Any] | None = None,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.config = config
        self._sleep = sleep
        self._clock = clock
        self._clients: dict[str, Any] = {}
        self._flow_sems: dict[str, threading.Semaphore] = {}
        self._breakers: dict[str, CircuitBreaker] = {}
        self._global_sem = threading.Semaphore(max(1, int(config.global_concurrency)))
        self._pool_lock = threading.Lock()
        self._pool: concurrent.futures.ThreadPoolExecutor | None = None

        for fid, fcfg in config.flows.items():
            if clients and fid in clients:
                self._clients[fid] = clients[fid]
            elif fcfg.enabled:
                self._clients[fid] = DifyFlowClient(fcfg.base_url, fcfg.api_key)
            self._flow_sems[fid] = threading.Semaphore(max(1, int(fcfg.concurrency)))
            self._breakers[fid] = CircuitBreaker(
                failure_threshold=fcfg.cb_failures,
                open_seconds=fcfg.cb_open_seconds,
                half_open_max=1,
                clock=clock,
            )

        if clients:
            for fid, cli in clients.items():
                self._clients.setdefault(fid, cli)
                self._flow_sems.setdefault(fid, threading.Semaphore(4))
                self._breakers.setdefault(
                    fid,
                    CircuitBreaker(
                        failure_threshold=config.cb_failures,
                        open_seconds=config.cb_open_seconds,
                        half_open_max=1,
                        clock=clock,
                    ),
                )

    def _get_pool(self) -> concurrent.futures.ThreadPoolExecutor:
        with self._pool_lock:
            if self._pool is None:
                max_w = max(4, int(self.config.global_concurrency) * 2)
                self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=max_w, thread_name_prefix='hx-flow')
            return self._pool

    def close(self) -> None:
        with self._pool_lock:
            pool = self._pool
            self._pool = None
        if pool is not None:
            pool.shutdown(wait=False)

    def get_client(self, flow: str) -> Any | None:
        return self._clients.get(flow)

    def _flow_cfg(self, flow: str) -> FlowConfig:
        if flow in self.config.flows:
            return self.config.flows[flow]
        return FlowConfig(
            flow_id=flow,
            category='residual_slots',
            base_url=self.config.base_url,
            api_key='',
            timeout_ms=self.config.timeout_ms,
            concurrency=4,
            max_retries=self.config.max_retries,
            cb_failures=self.config.cb_failures,
            cb_open_seconds=self.config.cb_open_seconds,
        )

    def run_one(self, call: FlowCall, deadline: Deadline | None = None) -> FlowResult:
        dl = deadline or Deadline(self.config.deadline_ms, clock=self._clock)
        flow = str(getattr(call.flow, 'value', call.flow))
        seg_id = str(call.segment_id or 's1')
        t0 = time.perf_counter()

        if dl.expired():
            return FlowResult(flow=flow, segment_id=seg_id, status='skipped_deadline', latency_ms=0.0, attempts=0, error_code='DEADLINE_EXPIRED')

        client = self._clients.get(flow)
        if client is None:
            return FlowResult(flow=flow, segment_id=seg_id, status='skipped_policy', latency_ms=0.0, attempts=0, error_code='CLIENT_NOT_CONFIGURED')

        fcfg = self._flow_cfg(flow)
        flow_timeout_s = float(call.timeout_ms or fcfg.timeout_ms or self.config.timeout_ms) / 1000.0
        max_attempts = 1 + max(0, int(fcfg.max_retries))
        fsem = self._flow_sems[flow]
        cb = self._breakers[flow]

        rem_before_sem = dl.remaining_s()
        if rem_before_sem <= 0.0:
            return FlowResult(flow=flow, segment_id=seg_id, status='skipped_deadline', latency_ms=(time.perf_counter() - t0) * 1000, attempts=0, error_code='DEADLINE_EXPIRED')

        # 非消耗式快速拒绝：开路窗口内或半开探针已满时 0 ms 返回，不去排队抢信号量干等到 deadline。
        # 真正的 try_acquire() 仍放在信号量之后，避免探针名额在排队期间被白白占住。
        if cb.would_reject():
            return FlowResult(flow=flow, segment_id=seg_id, status='circuit_open', latency_ms=(time.perf_counter() - t0) * 1000, attempts=0, error_code='CIRCUIT_OPEN')

        if not self._global_sem.acquire(timeout=rem_before_sem):
            return FlowResult(flow=flow, segment_id=seg_id, status='skipped_deadline', latency_ms=(time.perf_counter() - t0) * 1000, attempts=0, error_code='DEADLINE_EXPIRED')
        try:
            rem_flow_sem = dl.remaining_s()
            if rem_flow_sem <= 0.0 or not fsem.acquire(timeout=rem_flow_sem):
                return FlowResult(flow=flow, segment_id=seg_id, status='skipped_deadline', latency_ms=(time.perf_counter() - t0) * 1000, attempts=0, error_code='DEADLINE_EXPIRED')
            try:
                allowed, is_probe = cb.try_acquire()
                if not allowed:
                    return FlowResult(flow=flow, segment_id=seg_id, status='circuit_open', latency_ms=(time.perf_counter() - t0) * 1000, attempts=0, error_code='CIRCUIT_OPEN')
                cb_settled = False
                try:
                    attempts = 0
                    last_err_code = 'UPSTREAM_ERROR'
                    while attempts < max_attempts:
                        rem = dl.remaining_s()
                        if rem <= 0.0:
                            if attempts > 0:
                                cb.record_failure(probe_owned=is_probe)
                                cb_settled = True
                            return FlowResult(
                                flow=flow,
                                segment_id=seg_id,
                                status='timeout' if attempts > 0 else 'skipped_deadline',
                                latency_ms=(time.perf_counter() - t0) * 1000,
                                attempts=attempts,
                                error_code='DEADLINE_EXPIRED',
                            )
                        attempts += 1
                        eff_timeout = min(flow_timeout_s, rem)
                        try:
                            if call.files:
                                raw_res = client.run(call.inputs, timeout_s=eff_timeout, files=call.files)
                            else:
                                raw_res = client.run(call.inputs, timeout_s=eff_timeout)
                            cb.record_success()
                            cb_settled = True
                            raw_txt = getattr(raw_res, 'text', '')
                            run_id = getattr(raw_res, 'run_id', None)
                            parsed, schema_err = parse_output(flow, raw_txt)
                            if parsed is None:
                                return FlowResult(
                                    flow=flow,
                                    segment_id=seg_id,
                                    status='bad_output',
                                    output=None,
                                    run_id=run_id,
                                    latency_ms=(time.perf_counter() - t0) * 1000,
                                    attempts=attempts,
                                    error_code=schema_err or 'SCHEMA_INVALID',
                                    raw_text=raw_txt,
                                )
                            return FlowResult(
                                flow=flow,
                                segment_id=seg_id,
                                status='ok',
                                output=parsed,
                                run_id=run_id,
                                latency_ms=(time.perf_counter() - t0) * 1000,
                                attempts=attempts,
                                error_code=None,
                                raw_text=raw_txt,
                            )
                        except (TimeoutError, socket.timeout):
                            cb.record_failure(probe_owned=is_probe)
                            cb_settled = True
                            return FlowResult(
                                flow=flow,
                                segment_id=seg_id,
                                status='timeout',
                                latency_ms=(time.perf_counter() - t0) * 1000,
                                attempts=attempts,
                                error_code='TIMEOUT',
                            )
                        except Exception as exc:  # noqa: BLE001
                            last_err_code = str(getattr(exc, 'code', None) or type(exc).__name__)
                            if is_transient(exc):
                                if attempts < max_attempts and not dl.expired(0.02):
                                    backoff = min(0.05 * (2 ** (attempts - 1)), dl.remaining_s())
                                    if backoff > 0:
                                        self._sleep(backoff)
                                    continue
                                cb.record_failure(probe_owned=is_probe)
                                cb_settled = True
                                return FlowResult(
                                    flow=flow,
                                    segment_id=seg_id,
                                    status='transient_error',
                                    latency_ms=(time.perf_counter() - t0) * 1000,
                                    attempts=attempts,
                                    error_code=last_err_code,
                                )
                            cb.record_failure(probe_owned=is_probe)
                            cb_settled = True
                            return FlowResult(
                                flow=flow,
                                segment_id=seg_id,
                                status='error',
                                latency_ms=(time.perf_counter() - t0) * 1000,
                                attempts=attempts,
                                error_code=last_err_code,
                            )
                    cb.record_failure(probe_owned=is_probe)
                    cb_settled = True
                    return FlowResult(
                        flow=flow,
                        segment_id=seg_id,
                        status='transient_error',
                        latency_ms=(time.perf_counter() - t0) * 1000,
                        attempts=attempts,
                        error_code=last_err_code,
                    )
                finally:
                    if is_probe and not cb_settled:
                        cb.release_probe(owned=True)
            finally:
                fsem.release()
        finally:
            self._global_sem.release()

    def run_many(self, calls: list[FlowCall], deadline: Deadline | None = None) -> list[FlowResult]:
        if not calls:
            return []
        dl = deadline or Deadline(self.config.deadline_ms, clock=self._clock)
        if len(calls) == 1:
            return [self.run_one(calls[0], dl)]
        pool = self._get_pool()
        results: list[FlowResult | None] = [None] * len(calls)
        fut_map = {pool.submit(self.run_one, c, dl): idx for idx, c in enumerate(calls)}
        for fut in concurrent.futures.as_completed(fut_map):
            idx = fut_map[fut]
            try:
                results[idx] = fut.result()
            except Exception as exc:  # noqa: BLE001
                c = calls[idx]
                results[idx] = FlowResult(
                    flow=str(c.flow),
                    segment_id=str(c.segment_id),
                    status='error',
                    attempts=1,
                    error_code=type(exc).__name__,
                )
        return [r for r in results if r is not None]
