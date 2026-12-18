"""华夏资金（Money Market）与现券（Spot Bond）统一会话级并发调度器（纯标准库）。

核心并发契约：
1. 以会话（Session，如 `a1-b1`、`a1-b2`、`a1-b3`，即本方交易员/账户 `a1` 与交易对手/群组 `b1` 的独立会话）为状态隔离与调度单位。
2. **不同会话之间（`a1-b1` vs `a1-b2` vs `a1-b3`）并行执行**：充分利用多线程工作池并发调用解析管线 / Dify 工作流。
3. **同一会话内部（`a1-b1` 的 m1 -> m2 -> m3）严格串行执行**：单会话持有独立互斥锁与 FIFO 队列，后一条消息必须等待前一条消息完成状态归约（`state_{t} -> state_{t+1}`）后方可启动，严禁同会话乱序或并发重入。
"""
from __future__ import annotations

from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor
import json
import threading
import time
from typing import Callable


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
    ) -> None:
        if max_workers < 1:
            raise ValueError('MAX_WORKERS_MUST_BE_POSITIVE')
        self._step_handler = step_handler
        self._max_workers = int(max_workers)
        self._on_step_done = on_step_done
        self._halt_session_on_error = bool(halt_session_on_error)
        self._retain_state_json = bool(retain_state_json)
        self._max_order_history = max(16, int(max_order_history))
        self._pool = ThreadPoolExecutor(max_workers=self._max_workers, thread_name_prefix='hx-session')
        self._coord_lock = threading.Lock()
        self._session_locks: dict[str, threading.Lock] = {}
        self._session_queues: dict[str, deque[tuple[dict, Future]]] = {}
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
        self._pool.shutdown(wait=True)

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
            self._session_queues.pop(session_key, None)
            self._in_flight_per_session.pop(session_key, None)
            self._faulted_sessions.pop(session_key, None)
            processed = self._processed_per_session.pop(session_key, None)
            self._execution_order_per_session.pop(session_key, None)
            if processed is not None:
                self._evicted_sessions += 1
                self._evicted_messages += int(processed)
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
            q = self._session_queues.setdefault(skey, deque())
            if skey not in self._session_locks:
                self._session_locks[skey] = threading.Lock()
            q.append((message, fut))
            should_schedule = skey not in self._session_active
            if should_schedule:
                self._session_active.add(skey)
        if should_schedule:
            self._pool.submit(self._drain_session_queue, skey)
        return fut

    def _drain_session_queue(self, session_key: str) -> None:
        session_lock = self._session_locks[session_key]
        while True:
            with self._coord_lock:
                q = self._session_queues.get(session_key)
                if not q:
                    self._session_active.discard(session_key)
                    return
                message, fut = q.popleft()

            if fut.cancelled():
                continue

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
                    if already_faulted:
                        with self._coord_lock:
                            self._processed_per_session[session_key] = self._processed_per_session.get(session_key, 0) + 1
                            ord_q = self._execution_order_per_session.get(session_key)
                            if ord_q is None:
                                ord_q = deque(maxlen=self._max_order_history)
                                self._execution_order_per_session[session_key] = ord_q
                            ord_q.append(str(message.get('message_id', '')))
                            self._blocked_messages += 1
                        step_payload = {
                            'session_key': session_key,
                            'message_id': message.get('message_id'),
                            'execution': 'blocked_after_failed_message',
                            'error': 'BLOCKED_AFTER_PREVIOUS_ERROR',
                            'elapsed_ms': 0.0,
                            'result': _make_error_spot_result(message, 'BLOCKED_AFTER_PREVIOUS_ERROR', blocked=True),
                            'state_json': prev_state if self._retain_state_json else '{}',
                        }
                        if self._on_step_done is not None:
                            try:
                                self._on_step_done(step_payload)
                            except Exception:
                                pass
                        fut.set_result(step_payload)
                    else:
                        result_obj, next_state = self._step_handler(message, prev_state)
                        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                        with self._coord_lock:
                            self._states[session_key] = next_state
                            self._processed_per_session[session_key] = self._processed_per_session.get(session_key, 0) + 1
                            ord_q = self._execution_order_per_session.get(session_key)
                            if ord_q is None:
                                ord_q = deque(maxlen=self._max_order_history)
                                self._execution_order_per_session[session_key] = ord_q
                            ord_q.append(str(message.get('message_id', '')))
                        step_payload = {
                            'session_key': session_key,
                            'message_id': message.get('message_id'),
                            'execution': 'succeeded',
                            'error': None,
                            'elapsed_ms': elapsed_ms,
                            'result': result_obj,
                            'state_json': next_state if self._retain_state_json else '{}',
                        }
                        if self._on_step_done is not None:
                            try:
                                self._on_step_done(step_payload)
                            except Exception:
                                pass
                        fut.set_result(step_payload)
                except BaseException as exc:
                    if (
                        self._halt_session_on_error
                        and isinstance(exc, Exception)
                        and not str(exc).startswith('INTRA_SESSION_SERIAL_VIOLATION:')
                    ):
                        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 3)
                        err_str = f'{type(exc).__name__}: {str(exc)[:240]}'
                        with self._coord_lock:
                            self._faulted_sessions[session_key] = err_str
                            self._processed_per_session[session_key] = self._processed_per_session.get(session_key, 0) + 1
                            ord_q = self._execution_order_per_session.get(session_key)
                            if ord_q is None:
                                ord_q = deque(maxlen=self._max_order_history)
                                self._execution_order_per_session[session_key] = ord_q
                            ord_q.append(str(message.get('message_id', '')))
                            self._failed_messages += 1
                        err_res = _make_error_spot_result(message, err_str, blocked=False)
                        if getattr(exc, 'run_id', None) or getattr(exc, 'attempts', None):
                            err_res['_dify_proof'] = {
                                'workflow_run_id': getattr(exc, 'run_id', None),
                                'workflow_id': None,
                                'dify_elapsed_seconds': None,
                                'attempts': len(getattr(exc, 'attempts', None) or ()),
                            }
                        step_payload = {
                            'session_key': session_key,
                            'message_id': message.get('message_id'),
                            'execution': 'failed',
                            'error': err_str,
                            'elapsed_ms': elapsed_ms,
                            'result': err_res,
                            'state_json': prev_state if self._retain_state_json else '{}',
                        }
                        if self._on_step_done is not None:
                            try:
                                self._on_step_done(step_payload)
                            except Exception:
                                pass
                        fut.set_result(step_payload)
                    else:
                        fut.set_exception(exc)
                finally:
                    with self._coord_lock:
                        self._in_flight_per_session[session_key] = max(0, self._in_flight_per_session.get(session_key, 1) - 1)
                        self._active_sessions_now = max(0, self._active_sessions_now - 1)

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
        with self._coord_lock:
            for skey, msg, fut in prepared_pairs:
                q = self._session_queues.setdefault(skey, deque())
                if skey not in self._session_locks:
                    self._session_locks[skey] = threading.Lock()
                q.append((msg, fut))
                if skey not in self._session_active:
                    self._session_active.add(skey)
                    to_schedule.append(skey)
        for skey in to_schedule:
            self._pool.submit(self._drain_session_queue, skey)
        return [f.result() for f in futures]


def make_spot_bond_step_handler(
    *,
    dsl_pre_fn=None,
    dify_client=None,
    master_data_json: str = '[]',
    history_window: int = 16,
) -> StepHandler:
    """构建现券（Spot Bond）单步会话状态归约处理器（支持线上 Dify 1.18 /v1/workflows/run 或离线内嵌节点）。"""
    if dify_client is not None:
        master_obj = (
            json.loads(master_data_json)
            if isinstance(master_data_json, str) and master_data_json.strip() not in ('', '[]')
            else None
        )
        session_histories: dict[str, list[dict]] = {}
        hist_lock = threading.Lock()

        def _live_spot_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
            conv_key = derive_session_key(message)
            with hist_lock:
                history_slice = list(session_histories.get(conv_key, ()))
            prev_state = json.loads(prev_state_json) if prev_state_json and prev_state_json != '{}' else {}
            wire_msg = {k: v for k, v in message.items() if k != 'original_images'}
            res, proof = dify_client.parse(
                wire_msg,
                prev_state,
                history_slice,
                [],
                master_data=master_obj,
            )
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
                    arr = session_histories.setdefault(conv_key, [])
                    arr.append(wire_msg)
                    if len(arr) > history_window:
                        del arr[:-history_window]
            return clean_res, next_st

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
        return json.loads(out['result_json']), out['state_json']

    return _step


def make_money_market_step_handler(
    *,
    dsl_pre_fn=None,
    llm_fn: Callable[[str], str] | None = None,
    dify_client=None,
    master_data_json: str = '[]',
) -> StepHandler:
    """构建华夏资金（Money Market）单步会话状态归约处理器（支持本地完整工作流管线或线上 DifyContextClient）。"""
    from huaxia.context_engine import _scope_date

    def _resolve_prev_state_for_date(message: dict, prev_state_json: str) -> str:
        if not prev_state_json or prev_state_json == '{}':
            return '{}'
        if message.get('reply_to_message_id') or message.get('reply_reference'):
            return prev_state_json
        try:
            st = json.loads(prev_state_json)
        except Exception:
            return prev_state_json
        if isinstance(st, dict) and st.get('business_date') and st.get('business_date') != _scope_date(message):
            return '{}'
        return prev_state_json

    if dify_client is not None:
        master_obj = json.loads(master_data_json) if isinstance(master_data_json, str) and master_data_json != '[]' else None
        money_histories: dict[str, list[dict]] = {}
        hist_lock = threading.Lock()

        def _live_step(message: dict, prev_state_json: str) -> tuple[dict, str]:
            conv_key = derive_session_key(message)
            eff_state_json = _resolve_prev_state_for_date(message, prev_state_json)
            prev_state = json.loads(eff_state_json) if eff_state_json != '{}' else None
            with hist_lock:
                hist_slice = list(money_histories.get(conv_key, ()))
            res, proof = dify_client.parse(message, prev_state, hist_slice, [], master_data=master_obj)
            is_blocked = res.get('processing_status') == 'security_blocked'
            if is_blocked:
                next_st = eff_state_json
            else:
                next_st = json.dumps(res.get('state', {}), ensure_ascii=False)
                with hist_lock:
                    arr = money_histories.setdefault(conv_key, [])
                    arr.append({k: v for k, v in message.items() if k != 'original_images'})
                    if len(arr) > 16:
                        del arr[:-16]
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
            return clean_res, next_st

        return _live_step

    if dsl_pre_fn is None:
        from huaxia.context_workflow import contextual_result, prepare_context as handler_fn, prepare_prompt
    else:
        handler_fn = dsl_pre_fn
        from huaxia.context_workflow import contextual_result, prepare_prompt

    def _step(message: dict, prev_state_json: str) -> tuple[dict, str]:
        eff_state_json = _resolve_prev_state_for_date(message, prev_state_json)
        msg_str = json.dumps(message, ensure_ascii=False)
        out = handler_fn(
            msg_str,
            eff_state_json,
            '[]',
            False,
            master_data_json,
        )
        if out.get('fast') == 'yes':
            res_obj = json.loads(out['result_json'])
            if res_obj.get('processing_status') == 'security_blocked':
                return res_obj, eff_state_json
            return res_obj, out['state_json']

        # 慢路径：完整经过 prepare_prompt -> llm_fn（未配置时默认返回空事件列表）-> contextual_result
        prompt_out = prepare_prompt(
            out['message_json'],
            out['state_json'],
            out.get('history_json', '[]'),
            '',
            out.get('security_base_state_json', ''),
        )
        if prompt_out.get('security_blocked') == 'yes':
            return json.loads(prompt_out['result_json']), eff_state_json
        model_text = llm_fn(prompt_out['payload_json']) if llm_fn is not None else '{"events": []}'
        fin_out = contextual_result(
            model_text,
            prompt_out['message_json'],
            out['state_json'],
            out.get('master_data_json', master_data_json),
            out.get('security_base_state_json', ''),
        )
        return json.loads(fin_out['result_json']), fin_out['state_json']

    return _step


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
