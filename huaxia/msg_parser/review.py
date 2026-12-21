"""F-D 只读异步复核队列与回调投递（ReviewFlag / ReviewQueue / CallableSink / HttpCallbackSink）。"""
from __future__ import annotations

import dataclasses
import hashlib
import hmac
import json
import queue
import threading
import time
import urllib.request
from typing import Any, Callable

from .llm.executor import Deadline, FlowExecutor
from .llm.flows import build_fd_call
from .rules.report import LLM_FIELD_ALIASES


@dataclasses.dataclass
class ReviewFlag:
    code: str
    field: str | None = None
    reason: str = ''
    evidence: str = ''
    rule_value: Any = None
    suspected_value: Any = None
    target_ref: str | None = None
    confidence: float = 1.0
    source: str = 'F-D'

    def to_dict(self) -> dict[str, Any]:
        return {
            'code': self.code,
            'field': self.field,
            'reason': self.reason,
            'evidence': self.evidence,
            'rule_value': self.rule_value,
            'suspected_value': self.suspected_value,
            'target_ref': self.target_ref,
            'confidence': float(self.confidence),
            'source': self.source,
        }


class CallableSink:
    """进程内回调接收器（用于嵌入式集成或单元测试）。"""

    def __init__(self, fn: Callable[..., Any]) -> None:
        self._fn = fn

    def deliver(self, review_ctx: dict[str, Any], flags: list[ReviewFlag], meta: dict[str, Any] | None = None) -> bool:
        try:
            res = self._fn(review_ctx, flags, meta)
            return True if res is None else bool(res)
        except TypeError:
            res = self._fn(review_ctx, flags)
            return True if res is None else bool(res)


class HttpCallbackSink:
    """独立 HTTP 服务模式下向 msg_receiver `/v1/internal/review-flags` 异步回写复核结果。"""

    def __init__(self, callback_url: str, secret: str = '', *, timeout_s: float = 5.0) -> None:
        base = str(callback_url or '').rstrip('/')
        self.url = base if base.endswith('/review-flags') else f'{base}/v1/internal/review-flags'
        self.secret = str(secret or '')
        self.timeout_s = float(timeout_s)
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def deliver(self, review_ctx: dict[str, Any], flags: list[ReviewFlag], meta: dict[str, Any] | None = None) -> bool:
        payload = {
            'domain': review_ctx.get('domain', 'spot_bond'),
            'session_id': review_ctx.get('session_id') or review_ctx.get('conversation_id'),
            'session_epoch': review_ctx.get('session_epoch', ''),
            'message_id': review_ctx.get('message_id'),
            'status': 'done',
            'flags': [f.to_dict() for f in flags],
            'meta': dict(meta or {}),
        }
        raw = json.dumps(payload, ensure_ascii=False).encode('utf-8')
        headers = {'Content-Type': 'application/json; charset=utf-8'}
        if self.secret:
            ts = str(int(time.time()))
            sig = hmac.new(self.secret.encode('utf-8'), ts.encode('utf-8') + b'.' + raw, hashlib.sha256).hexdigest()
            headers['X-Huaxia-Timestamp'] = ts
            headers['X-Huaxia-Signature'] = sig
        req = urllib.request.Request(self.url, data=raw, method='POST', headers=headers)
        try:
            with self._opener.open(req, timeout=self.timeout_s) as resp:
                return 200 <= int(getattr(resp, 'status', 200)) < 300
        except Exception:  # noqa: BLE001
            return False


class ReviewQueue:
    """有界非阻塞异步复核队列：队列满时丢弃不阻塞主链路，结论只进 review_flags 永不回改业务状态。"""

    def __init__(
        self,
        executor: FlowExecutor,
        sink: Any | None = None,
        *,
        maxsize: int = 100,
        workers: int = 1,
        timeout_ms: int = 180000,
    ) -> None:
        self.executor = executor
        self.sink = sink
        self.timeout_ms = max(200, int(timeout_ms))
        self._queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=max(1, int(maxsize)))
        self._closed = False
        self._threads: list[threading.Thread] = []
        for i in range(max(1, int(workers))):
            t = threading.Thread(target=self._worker_loop, name=f'hx-review-{i}', daemon=True)
            t.start()
            self._threads.append(t)

    def submit(self, job: dict[str, Any]) -> bool:
        if self._closed:
            return False
        try:
            self._queue.put_nowait(job)
            return True
        except queue.Full:
            return False

    def _worker_loop(self) -> None:
        while not self._closed:
            try:
                job = self._queue.get(timeout=0.2)
            except queue.Empty:
                continue
            if job is None:
                self._queue.task_done()
                break
            try:
                self._process_job(job)
            except Exception:  # noqa: BLE001
                pass
            finally:
                self._queue.task_done()

    def _process_job(self, job: dict[str, Any]) -> None:
        call = build_fd_call(
            job['message'],
            job['state_before'],
            job['result_after'],
            job.get('history'),
        )
        res = self.executor.run_one(call, Deadline(self.timeout_ms))
        flags: list[ReviewFlag] = list(job.get('sync_flags') or [])
        applied_fields = set(job.get('applied_patch_fields') or ())

        if res.status == 'ok' and isinstance(res.output, dict):
            for fl in res.output.get('flags') or []:
                if not isinstance(fl, dict):
                    continue
                raw_field = str(fl.get('field') or '')
                norm_field = LLM_FIELD_ALIASES.get(raw_field, raw_field)
                code = str(fl.get('code') or 'OTHER')
                if norm_field in applied_fields or raw_field in applied_fields:
                    code = f'{code}:LLM_PATCH'
                flags.append(ReviewFlag(
                    code=code,
                    field=norm_field or None,
                    reason=str(fl.get('reason') or ''),
                    evidence=str(fl.get('evidence') or ''),
                    rule_value=fl.get('rule_value'),
                    suspected_value=fl.get('suspected_value'),
                    target_ref=job.get('focus_target_ref'),
                    confidence=float(fl.get('confidence') or 0.8),
                    source='F-D',
                ))

        if self.sink is not None:
            self.sink.deliver(
                job['context'],
                flags,
                meta={'run_id': res.run_id, 'status': res.status, 'latency_ms': res.latency_ms},
            )

    def drain_sync(self, timeout_s: float = 5.0) -> bool:
        end = time.monotonic() + max(0.05, float(timeout_s))
        while time.monotonic() < end:
            if self._queue.unfinished_tasks == 0:
                return True
            time.sleep(0.01)
        return self._queue.unfinished_tasks == 0

    def close(self) -> None:
        self._closed = True
        for _ in self._threads:
            try:
                self._queue.put_nowait(None)
            except queue.Full:
                pass
