"""华夏资金（Money Market）与现券（Spot Bond）统一会话级并发调度器（纯标准库）。

核心并发契约：
1. 以会话（Session，如 `a1-b1`、`a1-b2`、`a1-b3`，即本方交易员/账户 `a1` 与交易对手/群组 `b1` 的独立会话）为状态隔离与调度单位。
2. **不同会话之间（`a1-b1` vs `a1-b2` vs `a1-b3`）并行执行**：充分利用多线程工作池并发调用解析管线 / Dify 工作流。
3. **同一会话内部（`a1-b1` 的 m1 -> m2 -> m3）严格串行执行**：单会话持有独立互斥锁与 FIFO 队列，后一条消息必须等待前一条消息完成状态归约（`state_{t} -> state_{t+1}`）后方可启动，严禁同会话乱序或并发重入。
"""
from __future__ import annotations

from collections import OrderedDict, deque
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor, as_completed
from copy import deepcopy
import hashlib
import json
import threading
import time
from typing import Callable

from huaxia.parser_images import MAX_ATTACHMENTS, available_images, decode_images
from huaxia.workflow_wire import loads_workflow_object, validate_workflow_identity


def build_session_pair_id(our_party: str | None, counterparty: str | None, prefix: str = '') -> str:
    """构建标准 `a1-b1` 会话标识（本方 a1 - 对手方 b1）。"""
    a = str(our_party or 'local').strip() or 'local'
    b = str(counterparty or 'peer').strip() or 'peer'
    pair = f'{a}-{b}'
    return f'{prefix}::{pair}' if prefix else pair


def derive_session_key(message: dict) -> str:
    """从资金或现券消息对象中提取会话调度键（优先显式 session_id / conversation_id，兼容 a1-b1 推导）。"""
    if not isinstance(message, dict):
        raise ValueError('MESSAGE_DICT_REQUIRED')
    if message.get('session_id'):
        return str(message['session_id']).strip()
    if message.get('our_trader_name') and message.get('counterparty_name'):
        prefix = str(message.get('source_sheet') or message.get('batch') or '').strip()
        return build_session_pair_id(message['our_trader_name'], message['counterparty_name'], prefix=prefix)
    src_acc = str(message.get('source_account_id') or '').strip()
    conv_id = str(message.get('conversation_id') or '').strip()
    if src_acc and conv_id and not conv_id.startswith((src_acc + '-', 'conv::', 'session::')):
        return f'{src_acc}-{conv_id}'
    if conv_id:
        return conv_id
    raise ValueError('SESSION_KEY_MISSING')


def _message_scope(message: dict) -> tuple[str, str]:
    return tuple(str(message.get(k) or '').strip() for k in ('source_account_id', 'conversation_id'))


def bind_session_scope(scopes: dict, key: str, message: dict) -> None:
    """显式会话号或双方名称相同也不能跨账户、跨对话共享状态。"""
    scope = _message_scope(message)
    if scopes.setdefault(key, scope) != scope:
        raise ValueError('SESSION_SCOPE_MISMATCH')


StepHandler = Callable[[dict, str], tuple[dict, str]]


def _make_error_spot_result(message: dict, error_str: str, *, blocked: bool = False) -> dict:
    status = 'blocked_after_error' if blocked else 'error'
    return {
        'message_id': message.get('message_id'),
        'conversation_id': message.get('conversation_id') or message.get('session_id'),
        'processing_status': status,
        'error': error_str,
        'message_intents': [],
        'message_analysis': {
            'primary_intent': 'BLOCKED' if blocked else 'ERROR',
            'attribution_level': 'NONE',
            'attribution_reason': error_str,
            'shorthand_recognitions': [],
            'target_inquiry_ids': [],
            'target_fuzzy_inquiry_ids': [],
            'target_quote_ids': [],
        },
        'quote_results': [],
        'fuzzy_inquiry_results': [],
        'current_results': [],
        'final_results': [],
        'amendment_results': [],
        'deal_results': [],
        'business_records': [],
        'changes': [],
        'issues': [
            {
                'code': 'BLOCKED_AFTER_PREVIOUS_ERROR' if blocked else 'STEP_EXECUTION_ERROR',
                'detail': error_str,
            }
        ],
    }


class SessionParallelDispatcher:
    """跨会话并行、同会话严格串行的通用执行器（同时支持批量重放 run_batch 与实时流式投递 submit）。"""

    def __init__(
        self,
        step_handler: StepHandler,
        *,
        max_workers: int = 8,
        initial_states: dict[str, str] | None = None,
        on_step_done: Callable[[dict], None] | None = None,
        halt_session_on_error: bool = False,
        retain_state_json: bool = True,
        max_order_history: int = 2000,
        quantum: int = 1,
        on_evict: Callable[[str], None] | None = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError('MAX_WORKERS_MUST_BE_POSITIVE')
        self._step_handler = step_handler
        self._max_workers = int(max_workers)
        self._on_step_done = on_step_done
        self._on_evict = on_evict
        self._halt_session_on_error = bool(halt_session_on_error)
        self._retain_state_json = bool(retain_state_json)
        self._max_order_history = max(16, int(max_order_history))
        self._quantum = max(1, int(quantum))
        self._pool = ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix='hx-session')
        self._coord_lock = threading.Lock()
        self._drained = threading.Condition(self._coord_lock)
        self._closed = False
        self._rejecting = 0
        self._local = threading.local()
        self._session_locks: dict[str, threading.Lock] = {}
        self._session_scopes: dict[str, tuple[str, str]] = {}
        self._session_queues: dict[str, deque[tuple[dict, Future, object | None]]] = {}
        self._session_active: set[str] = set()
        self._states: dict[str, str] = dict(initial_states or {})
        self._faulted_sessions: dict[str, str] = {}
        self._failed_messages = 0
        self._blocked_messages = 0

        # 运行期并发与串行性审计指标
        self._in_flight_per_session: dict[str, int] = {}
        self._active_sessions_now = 0
        self._peak_parallel_sessions = 0
        self._max_intra_session_concurrency = 0
        self._intra_session_violations = 0
        self._processed_per_session: dict[str, int] = {}
        self._execution_order_per_session: dict[str, deque[str]] = {}
        # 已淘汰会话的汇总计数（按会话明细已释放，只保留总数）
        self._evicted_sessions = 0
        self._evicted_messages = 0

    def close(self) -> None:
        """停止接收新消息，保留时间片轮转，等已接收的消息全部结算后再关闭线程池。"""
        if getattr(self._local, 'dispatching', False):
            raise RuntimeError('DISPATCHER_CANNOT_CLOSE_FROM_WORKER')
        with self._drained:
            self._closed = True
            self._drained.wait_for(lambda: not self._session_active and not self._rejecting)
        self._pool.shutdown(wait=True)

    def _release_session_locked(self, session_key: str) -> None:
        self._session_active.discard(session_key)
        if self._closed and not self._session_active:
            self._drained.notify_all()

    def _schedule(self, session_key: str) -> None:
        # 线程池先入队再启动线程。若线程启动失败，残留的工作项不能接管后来重试的同名会话。
        gate = threading.Lock()
        accepted = False

        def run(key: str) -> None:
            with gate:
                if not accepted:
                    return
            self._drain_session_queue(key)

        with gate:
            self._pool.submit(run, session_key)
            accepted = True

    def _reject_queued(self, session_keys: list[str], exc: BaseException) -> None:
        # 首投或重投期间，其他调用方可能已向同一队列追加消息并拿到 Future。
        with self._drained:
            pending = [item[1] for key in session_keys for item in self._session_queues.pop(key, ())]
            self._session_active.difference_update(session_keys)
            self._rejecting += 1
        # Future 回调可能查询状态或投递新任务，不能在协调锁内调用。
        previous = getattr(self._local, 'dispatching', False)
        self._local.dispatching = True
        try:
            for fut in pending:
                if fut.set_running_or_notify_cancel():
                    fut.set_exception(exc)
        finally:
            self._local.dispatching = previous
            with self._drained:
                self._rejecting -= 1
                if self._closed:
                    self._drained.notify_all()

    def __enter__(self) -> 'SessionParallelDispatcher':
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def get_session_state(self, session_key: str) -> str:
        with self._coord_lock:
            return self._states.get(session_key, '{}')

    def evict_session(self, session_key: str) -> bool:
        """安全淘汰空闲会话状态与锁表，避免长期运行后按 session_key 无上限堆积内存。"""
        with self._coord_lock:
            if session_key in self._session_active:
                return False
            q = self._session_queues.get(session_key)
            if q:
                return False
            self._states.pop(session_key, None)
            self._session_locks.pop(session_key, None)
            self._session_scopes.pop(session_key, None)
            self._session_queues.pop(session_key, None)
            self._in_flight_per_session.pop(session_key, None)
            self._faulted_sessions.pop(session_key, None)
            processed = self._processed_per_session.pop(session_key, None)
            self._execution_order_per_session.pop(session_key, None)
            if processed is not None:
                self._evicted_sessions += 1
                self._evicted_messages += int(processed)
        for hook in (self._on_evict, getattr(self._step_handler, 'evict_session', None)):
            if callable(hook):
                try:
                    hook(session_key)
                except Exception:
                    pass
        return True

    def stats(self) -> dict:
        with self._coord_lock:
            return {
                'max_workers': self._max_workers,
                'total_sessions': len(self._processed_per_session) + self._evicted_sessions,
                'total_messages': sum(self._processed_per_session.values()) + self._evicted_messages,
                'evicted_sessions': self._evicted_sessions,
                'peak_parallel_sessions': self._peak_parallel_sessions,
                'max_intra_session_concurrency': self._max_intra_session_concurrency,
                'intra_session_violations': self._intra_session_violations,
                'failed_messages': self._failed_messages,
                'blocked_messages': self._blocked_messages,
                'faulted_sessions': dict(self._faulted_sessions),
                'messages_per_session': dict(self._processed_per_session),
                'execution_order_per_session': {k: list(v) for k, v in self._execution_order_per_session.items()},
            }

    def submit(self, message: dict, session_key: str | None = None) -> Future:
        """实时流式投递单条消息：同 session_key 自动进入该会话串行 FIFO 队列；不同 session_key 立即并行调度。"""
        skey = session_key or derive_session_key(message)
        fut: Future = Future()
        with self._coord_lock:
            if self._closed:
                raise RuntimeError('DISPATCHER_CLOSED')
            bind_session_scope(self._session_scopes, skey, message)
            q = self._session_queues.setdefault(skey, deque())
            if skey not in self._session_locks:
                self._session_locks[skey] = threading.Lock()
            q.append((message, fut, None))
            should_schedule = skey not in self._session_active
            if should_schedule:
                self._session_active.add(skey)
        if should_schedule:
            try:
                self._schedule(skey)
            except BaseException as exc:
                self._reject_queued([skey], exc)
                raise
        return fut

    def _drain_session_queue(self, session_key: str) -> None:
        self._local.dispatching = True
        owns_active = True
        try:
            processed_in_quantum = 0
            while processed_in_quantum < self._quantum:
                message = None
                fut: Future | None = None
                batch_tag: object | None = None
                session_lock: threading.Lock | None = None
                while True:
                    with self._coord_lock:
                        q = self._session_queues.get(session_key)
                        if not q:
                            self._release_session_locked(session_key)
                            owns_active = False
                            return
                        session_lock = self._session_locks.get(session_key)
                        message, fut, batch_tag = q.popleft()
                    if fut.set_running_or_notify_cancel():
                        break

                if session_lock is None:
                    with self._coord_lock:
                        session_lock = self._session_locks.setdefault(session_key, threading.Lock())

                outcome_payload = None
                outcome_exc: BaseException | None = None
                # 会话级互斥锁：严格保证同一会话在任意时刻最多只有 1 条消息执行
                with session_lock:
                    with self._coord_lock:
                        cur_in_flight = self._in_flight_per_session.get(session_key, 0) + 1
                        self._in_flight_per_session[session_key] = cur_in_flight
                        if cur_in_flight > self._max_intra_session_concurrency:
                            self._max_intra_session_concurrency = cur_in_flight
                        if cur_in_flight > 1:
                            self._intra_session_violations += 1
                        self._active_sessions_now += 1
                        if self._active_sessions_now > self._peak_parallel_sessions:
                            self._peak_parallel_sessions = self._active_sessions_now
                        prev_state = self._states.get(session_key, '{}')
                        already_faulted = self._halt_session_on_error and (session_key in self._faulted_sessions)

                    t0 = time.perf_counter()
                    try:
                        if cur_in_flight > 1:
                            raise RuntimeError(f'INTRA_SESSION_SERIAL_VIOLATION:{session_key}')
                        next_state = prev_state
                        commit_history = None
                        duplicate = False
                        if already_faulted:
                            execution = 'blocked_after_failed_message'
                            error = 'BLOCKED_AFTER_PREVIOUS_ERROR'
                            result_obj = _make_error_spot_result(message, error, blocked=True)
                            elapsed_ms = 0.0
                        else:
                            try:
                                prepare = getattr(self._step_handler, '_prepare_for_commit', None)
                                if prepare is None:
                                    result_obj, next_state = self._step_handler(message, prev_state)
                                else:
                                    result_obj, next_state, commit_history, duplicate = prepare(message, prev_state)
                                execution, error = 'succeeded', None
                            except Exception as exc:
                                if not self._halt_session_on_error or str(exc).startswith('INTRA_SESSION_SERIAL_VIOLATION:'):
                                    raise
                                execution = 'failed'
                                error = f'{type(exc).__name__}: {str(exc)[:240]}'
                                result_obj = _make_error_spot_result(message, error)
                                if getattr(exc, 'run_id', None) or getattr(exc, 'attempts', None):
                                    result_obj['_dify_proof'] = {
                                        'workflow_run_id': getattr(exc, 'run_id', None),
                                        'workflow_id': None,
                                        'dify_elapsed_seconds': None,
                                        'attempts': len(getattr(exc, 'attempts', None) or ()),
                                    }
                            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)

                        step_payload = {
                            'session_key': session_key,
                            'message_id': message.get('message_id'),
                            'execution': execution,
                            'error': error,
                            'elapsed_ms': elapsed_ms,
                            'result': result_obj,
                            'state_json': next_state if self._retain_state_json else '{}',
                        }
                        # 回调负责必要持久化。失败时让 Future 抛出原异常，不重入回调或提交新状态。
                        persisted = False
                        try:
                            if self._on_step_done is not None and not duplicate:
                                self._on_step_done(step_payload)
                            persisted = True
                        finally:
                            with self._coord_lock:
                                if not persisted:
                                    self._failed_messages += 1
                                    self._faulted_sessions[session_key] = 'ON_STEP_DONE_FAILED'
                                elif execution == 'succeeded':
                                    if commit_history is not None:
                                        commit_history()
                                    self._states[session_key] = next_state
                                elif execution == 'failed':
                                    self._faulted_sessions[session_key] = error
                                    self._failed_messages += 1
                                else:
                                    self._blocked_messages += 1
                                self._processed_per_session[session_key] = self._processed_per_session.get(session_key, 0) + 1
                                order = self._execution_order_per_session.get(session_key)
                                if order is None:
                                    order = deque(maxlen=self._max_order_history)
                                    self._execution_order_per_session[session_key] = order
                                order.append(str(message.get('message_id', '')))
                        outcome_payload = step_payload
                        del step_payload, result_obj
                    except BaseException as exc:
                        outcome_exc = exc
                    finally:
                        with self._coord_lock:
                            self._in_flight_per_session[session_key] = max(0, self._in_flight_per_session.get(session_key, 1) - 1)
                            self._active_sessions_now = max(0, self._active_sessions_now - 1)

                processed_in_quantum += 1
                need_resubmit = False
                is_last_in_quantum = processed_in_quantum >= self._quantum
                cancelled_same_session: list[Future] = []
                with self._coord_lock:
                    q = self._session_queues.get(session_key)
                    if outcome_exc is not None and batch_tag is not None and q:
                        # 同批次单条失败时立即取消同会话后续未执行 Future，防止在脏状态上继续写库或外推
                        kept: deque[tuple[dict, Future, object | None]] = deque()
                        while q:
                            entry = q.popleft()
                            if entry[2] is batch_tag:
                                cancelled_same_session.append(entry[1])
                            else:
                                kept.append(entry)
                        if kept:
                            q.extend(kept)
                    if not q:
                        # 队空时先释放 _session_active 再唤醒 Future，保证 fut.result() 后立即 evict_session 零自旋成功
                        self._release_session_locked(session_key)
                        owns_active = False
                    elif is_last_in_quantum:
                        need_resubmit = True

                for cf in cancelled_same_session:
                    if cf.cancel():
                        cf.set_running_or_notify_cancel()

                if need_resubmit:
                    # 公平跨会话调度：时间片用尽且队非空时重新入线程池队尾，避免突发会话长期独占工作线程
                    owns_active = False
                    try:
                        self._schedule(session_key)
                    except BaseException as exc:
                        self._reject_queued([session_key], exc)

                if outcome_exc is not None:
                    fut.set_exception(outcome_exc)
                else:
                    fut.set_result(outcome_payload)
                del outcome_payload, outcome_exc

                if not owns_active:
                    return
        finally:
            self._local.dispatching = False
            if owns_active:
                self._reject_queued([session_key], RuntimeError('DISPATCHER_WORKER_STOPPED'))

    def run_batch(self, messages: list[dict], *, session_key_fn: Callable[[dict], str] | None = None) -> list[dict]:
        """批量输入消息流：不同会话并行执行，同一会话按输入先后顺序严格串行执行，最终按原消息顺序返回结果。"""
        futures: list[Future] = []
        to_schedule: list[str] = []
        prepared_pairs: list[tuple[str, dict, Future]] = []
        for msg in messages:
            skey = session_key_fn(msg) if session_key_fn is not None else derive_session_key(msg)
            fut: Future = Future()
            futures.append(fut)
            prepared_pairs.append((skey, msg, fut))
        batch_tag = object()
        with self._coord_lock:
            if self._closed:
                raise RuntimeError('DISPATCHER_CLOSED')
            # 先验证整批，避免后续冲突导致前面的消息已排队却没有调度线程。
            scopes = {}
            for skey, msg, _ in prepared_pairs:
                if skey in self._session_scopes:
                    scopes[skey] = self._session_scopes[skey]
                bind_session_scope(scopes, skey, msg)
            self._session_scopes.update(scopes)
            for skey, msg, fut in prepared_pairs:
                q = self._session_queues.setdefault(skey, deque())
                if skey not in self._session_locks:
                    self._session_locks[skey] = threading.Lock()
                q.append((msg, fut, batch_tag))
                if skey not in self._session_active:
                    self._session_active.add(skey)
                    to_schedule.append(skey)
        def _cancel_remaining_batch() -> None:
            cancelled: list[Future] = []
            with self._coord_lock:
                for skey in list(self._session_queues):
                    q = self._session_queues.get(skey)
                    if not q:
                        continue
                    kept: deque[tuple[dict, Future, object | None]] = deque()
                    while q:
                        entry = q.popleft()
                        if entry[2] is batch_tag:
                            cancelled.append(entry[1])
                        else:
                            kept.append(entry)
                    if kept:
                        q.extend(kept)
            for cf in cancelled:
                if cf.cancel():
                    cf.set_running_or_notify_cancel()

        for idx, skey in enumerate(to_schedule):
            try:
                self._schedule(skey)
            except BaseException as exc:
                self._reject_queued(to_schedule[idx:], exc)
                _cancel_remaining_batch()
                for rem_fut in futures:
                    if not rem_fut.done():
                        try:
                            rem_fut.result()
                        except BaseException:
                            pass
                raise
        failed_exc: BaseException | None = None
        for done_fut in as_completed(futures):
            try:
                done_fut.result()
            except CancelledError:
                pass
            except BaseException as exc:
                if failed_exc is None:
                    failed_exc = exc
                    _cancel_remaining_batch()
        if failed_exc is not None:
            for fut in futures:
                if fut.cancelled():
                    continue
                exc = fut.exception()
                if exc is not None:
                    raise exc
            raise failed_exc
        return [f.result() for f in futures]


def _workflow_state_json(value) -> str:
    state = loads_workflow_object(value, 'state')
    return json.dumps(state, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def _extract_step_images(message: dict) -> list[dict]:
    """提取可用于 Dify 上传的原图列表；缺件时不采用子集，兼容 base64、内存 bytes 及混合形态。"""
    originals = message.get('original_images')
    if not isinstance(originals, list) or not originals:
        return []
    for item in originals:
        if not isinstance(item, dict):
            return []
        has_bytes = 'bytes' in item and item.get('bytes') is not None
        status = item.get('status')
        if has_bytes:
            if status is not None and status != 'available':
                return []
        elif status != 'available':
            return []
    if len(originals) > MAX_ATTACHMENTS:
        raise ValueError('IMAGE_LIST_INVALID')
    out: list[dict] = []
    for item in originals:
        if 'bytes' in item and item.get('bytes') is not None:
            raw = item['bytes']
            if not isinstance(raw, bytes) or not raw:
                raise ValueError('IMAGE_BYTES_INVALID')
            digest = hashlib.sha256(raw).hexdigest()
            if (
                item.get('sha256') not in (None, '', digest)
                or ('size_bytes' in item and (type(item['size_bytes']) is not int or item['size_bytes'] != len(raw)))
            ):
                raise ValueError('IMAGE_IDENTITY_MISMATCH')
            out.append({'bytes': raw, 'sha256': digest})
        else:
            out.append(decode_images([item])[0])
    return out


def make_spot_bond_step_handler(
    *,
    dsl_pre_fn=None,
    dify_client=None,
    master_data_json: str = '[]',
    history_window: int = 16,
    max_history_sessions: int = 2048,
) -> StepHandler:
    """构建现券（Spot Bond）单步会话状态归约处理器（支持线上 Dify 1.18 /v1/workflows/run 或离线内嵌节点）。"""
    if dify_client is not None:
        master_obj = (
            json.loads(master_data_json)
            if isinstance(master_data_json, str) and master_data_json.strip() not in ('', '[]')
            else None
        )
        max_hist = max(1, int(max_history_sessions))
        session_histories: OrderedDict[tuple, list[dict]] = OrderedDict()
        hist_lock = threading.Lock()

        def _live_spot_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
            conv_key = (derive_session_key(message), *_message_scope(message))
            with hist_lock:
                if conv_key in session_histories:
                    session_histories.move_to_end(conv_key)
                    history_slice = list(session_histories[conv_key])
                else:
                    history_slice = []
            prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
            image_paths = _extract_step_images(message)
            wire_msg = {k: v for k, v in message.items() if k != 'original_images'}
            res, proof = dify_client.parse(
                wire_msg,
                prev_state,
                history_slice,
                image_paths,
                master_data=master_obj,
            )
            validate_workflow_identity(message, res, res.get('state') or {})
            is_blocked = res.get('processing_status') == 'security_blocked'
            if is_blocked:
                next_st = prev_state_json or '{}'
            else:
                next_st = json.dumps(res.get('state', {}), ensure_ascii=False, allow_nan=False)
            clean_res = {k: v for k, v in res.items() if k != 'state'}
            clean_res['_dify_proof'] = {
                'workflow_run_id': proof.get('workflow_run_id'),
                'workflow_id': proof.get('workflow_id'),
                'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                'total_tokens': proof.get('total_tokens'),
                'used_llm': proof.get('used_llm'),
                'attempts': len(proof.get('attempts') or ()),
            }
            if history_window > 0 and not is_blocked:
                with hist_lock:
                    arr = session_histories.get(conv_key)
                    if arr is None:
                        arr = []
                        session_histories[conv_key] = arr
                    else:
                        session_histories.move_to_end(conv_key)
                    arr.append(wire_msg)
                    if len(arr) > history_window:
                        del arr[:-history_window]
                    while len(session_histories) > max_hist:
                        session_histories.popitem(last=False)
            return clean_res, next_st

        def _evict_spot_history(session_key: str) -> None:
            with hist_lock:
                for ck in [k for k in session_histories if k[0] == session_key]:
                    session_histories.pop(ck, None)

        _live_spot_step.evict_session = _evict_spot_history  # type: ignore[attr-defined]
        _live_spot_step._session_histories = session_histories  # type: ignore[attr-defined]
        return _live_spot_step

    if dsl_pre_fn is None:
        from huaxia.spot_bond_workflow import prepare_spot_context as handler_fn
    else:
        handler_fn = dsl_pre_fn

    def _step(message: dict, prev_state_json: str) -> tuple[dict, str]:
        out = handler_fn(
            json.dumps(message, ensure_ascii=False),
            prev_state_json or '{}',
            '[]',
            False,
            master_data_json,
        )
        return loads_workflow_object(out['result_json'], 'result'), _workflow_state_json(out['state_json'])

    return _step


def make_money_market_step_handler(
    *,
    dsl_pre_fn=None,
    llm_fn: Callable[[str], str] | None = None,
    dify_client=None,
    master_data_json: str = '[]',
    max_history_sessions: int = 2048,
) -> StepHandler:
    """构建华夏资金（Money Market）单步会话状态归约处理器（支持本地完整工作流管线或线上 DifyContextClient）。"""
    from huaxia.context_engine import _scope_date, validate_deal_condition_rule
    from huaxia.conversation_storage import money_turn_input, money_write_day, rejected_reference
    from huaxia.persistence import MessageIdConflictError, compute_immutable_message_sha256
    from huaxia.terminal_messages import history_message

    max_hist = max(1, int(max_history_sessions))
    money_histories = OrderedDict()
    hist_lock = threading.Lock()

    def _prepare_for_commit(message: dict, prev_state_json: str):
        validate_deal_condition_rule(message.get('deal_condition_rule'))
        conv_key = (derive_session_key(message), *_message_scope(message))
        undated = not message.get('message_time')
        mid = message.get('message_id')
        digest = compute_immutable_message_sha256(message) if mid else None
        with hist_lock:
            cached = money_histories.get(conv_key)
        # 仅读取已提交的快照。工作副本由本轮持有，失败时不替换原日或触碰 LRU。
        if cached and cached[0] == prev_state_json:
            states, histories = dict(cached[1]), dict(cached[2])
            receipts = cached[3]
            if mid and mid in receipts:
                saved_digest, result = receipts[mid]
                if digest != saved_digest:
                    raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                return deepcopy(result), prev_state_json, None, True
        else:
            states, histories, receipts = {}, {}, {}
            if prev_state_json and prev_state_json != '{}':
                previous = loads_workflow_object(prev_state_json, 'state')
                states[previous.get('business_date') or ('' if undated else _scope_date(message))] = previous
        if undated:
            # 旧的无日期适配器只能延续无日期状态，不能借用任何交易日或跨日引用。
            if message.get('reply_to_message_id') or message.get('reply_reference') or message.get('reply_snapshot'):
                raise ValueError('MESSAGE_TIME_INVALID')
            before = deepcopy(states.get(''))
            history = deepcopy(histories.get('', []))
        else:
            _, before, history = money_turn_input(message, states, histories)
        if dify_client is not None:
            result, after = _live_step(message, before, history)
        else:
            result, after = _step(message, before, history)
        if result.get('processing_status') == 'security_blocked':
            return result, prev_state_json, None, False
        if undated and after.get('business_date'):
            raise ValueError('RESPONSE_DATE_MISMATCH')
        day = '' if undated else money_write_day(message, before, after)
        if rejected_reference(result):
            next_st = prev_state_json
        else:
            next_st = _workflow_state_json(after)
            states[day] = after
            histories[day] = [*histories.get(day, ())[-15:], history_message(message, legacy=True)]
        while len(states) > 7:
            oldest = next(iter(states))
            states.pop(oldest)
            histories.pop(oldest, None)
        saved_result = deepcopy(result) if mid else None

        def commit_history():
            with hist_lock:
                if mid:
                    receipts[mid] = (digest, saved_result)
                money_histories[conv_key] = (next_st, states, histories, receipts)
                money_histories.move_to_end(conv_key)
                while len(money_histories) > max_hist:
                    money_histories.popitem(last=False)

        return result, next_st, commit_history, False

    def _dated_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
        # 直接调用没有外部持久化回调，沿用原有二元返回接口。
        result, next_st, commit_history, _ = _prepare_for_commit(message, prev_state_json)
        if commit_history is not None:
            commit_history()
        return result, next_st

    def _evict_money_history(session_key: str) -> None:
        with hist_lock:
            for ck in [k for k in money_histories if k[0] == session_key]:
                money_histories.pop(ck, None)

    _dated_step.evict_session = _evict_money_history  # type: ignore[attr-defined]
    _dated_step._money_histories = money_histories  # type: ignore[attr-defined]
    _dated_step._prepare_for_commit = _prepare_for_commit  # type: ignore[attr-defined]

    if dify_client is not None:
        master_obj = json.loads(master_data_json) if isinstance(master_data_json, str) and master_data_json != '[]' else None
        def _live_step(message, prev_state, hist_slice):
            image_paths = _extract_step_images(message)
            wire_msg = {k: v for k, v in message.items() if k != 'original_images'}
            res, proof = dify_client.parse(wire_msg, prev_state, hist_slice, image_paths, master_data=master_obj)
            validate_workflow_identity(message, res, res.get('state') or {})
            clean_res = {k: v for k, v in res.items() if k != 'state'}
            if isinstance(proof, dict):
                clean_res['_dify_proof'] = {
                    'workflow_run_id': proof.get('workflow_run_id'),
                    'workflow_id': proof.get('workflow_id'),
                    'dify_elapsed_seconds': proof.get('dify_elapsed_seconds'),
                    'total_tokens': proof.get('total_tokens'),
                    'used_llm': proof.get('used_llm'),
                    'attempts': len(proof.get('attempts') or ()),
                }
            return clean_res, res.get('state', {})

        return _dated_step

    if dsl_pre_fn is None:
        from huaxia.context_workflow import contextual_result, prepare_context as handler_fn, prepare_money_model_prompt
    else:
        handler_fn = dsl_pre_fn
        from huaxia.context_workflow import contextual_result, prepare_money_model_prompt

    def _step(message, before, history):
        msg_str = json.dumps(message, ensure_ascii=False)
        out = handler_fn(
            msg_str,
            _workflow_state_json(before or {}),
            json.dumps(history, ensure_ascii=False),
            False,
            master_data_json,
        )
        if out.get('fast') == 'yes':
            res_obj = loads_workflow_object(out['result_json'], 'result')
            return res_obj, loads_workflow_object(out['state_json'], 'state')

        # 慢路径：完整经过 prepare_prompt -> llm_fn（未配置时默认返回空事件列表）-> contextual_result
        state_json = _workflow_state_json(out['state_json'])
        security_base = out.get('security_base_state_json', '')
        if security_base:
            security_base = _workflow_state_json(security_base)
        prompt_out = prepare_money_model_prompt(
            out['message_json'],
            state_json,
            out.get('history_json', '[]'),
            '',
            security_base,
        )
        if prompt_out.get('security_blocked') == 'yes':
            return loads_workflow_object(prompt_out['result_json'], 'result'), None
        model_text = llm_fn(prompt_out['payload_json']) if llm_fn is not None else '{"events": []}'
        fin_out = contextual_result(
            model_text,
            prompt_out['message_json'],
            state_json,
            out.get('master_data_json', master_data_json),
            security_base,
            model_refs_json=prompt_out['model_refs_json'],
        )
        return loads_workflow_object(fin_out['result_json'], 'result'), loads_workflow_object(fin_out['state_json'], 'state')

    return _dated_step


def run_spot_bond_sessions(
    messages: list[dict],
    *,
    max_workers: int = 8,
    dsl_pre_fn=None,
    dify_client=None,
    step_handler: StepHandler | None = None,
    master_data_json: str = '[]',
    session_key_fn: Callable[[dict], str] | None = None,
    on_step_done: Callable[[dict], None] | None = None,
    halt_session_on_error: bool = False,
) -> tuple[list[dict], dict]:
    """按会话并行、会话内串行执行现券消息流，返回 (按输入顺序排列的结果列表, 并发审计报告)。"""
    handler = step_handler or make_spot_bond_step_handler(
        dsl_pre_fn=dsl_pre_fn,
        dify_client=dify_client,
        master_data_json=master_data_json,
    )
    with SessionParallelDispatcher(
        handler,
        max_workers=max_workers,
        on_step_done=on_step_done,
        halt_session_on_error=halt_session_on_error,
    ) as dispatcher:
        outputs = dispatcher.run_batch(messages, session_key_fn=session_key_fn)
        report = dispatcher.stats()
    return outputs, report


def run_money_market_sessions(
    messages: list[dict],
    *,
    max_workers: int = 8,
    dsl_pre_fn=None,
    master_data_json: str = '[]',
    session_key_fn: Callable[[dict], str] | None = None,
) -> tuple[list[dict], dict]:
    """按会话并行、会话内串行执行华夏资金消息流，返回 (按输入顺序排列的结果列表, 并发审计报告)。"""
    handler = make_money_market_step_handler(dsl_pre_fn=dsl_pre_fn, master_data_json=master_data_json)
    with SessionParallelDispatcher(handler, max_workers=max_workers) as dispatcher:
        outputs = dispatcher.run_batch(messages, session_key_fn=session_key_fn)
        report = dispatcher.stats()
    return outputs, report
