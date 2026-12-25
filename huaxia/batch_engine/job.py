"""BatchJob 任务执行器：生命周期、快照轮询、跨会话并发执行与 Dify 降级冷却探针。"""

from __future__ import annotations

import http.client
import json
import logging
import os
import re
import secrets
import sqlite3
import threading
import time
import urllib.error
import zlib
from collections import Counter, OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timedelta, timezone

from huaxia.batch_engine._facade import facade_attr
from huaxia.batch_engine.errors import (
    BatchError,
    BatchProgramError,
    TASK_TYPE_LABELS,
    _ACTIVE_PHASES,
    _BATCH_ROW_FILTERS,
    _BATCH_VALUE_CODES,
    _DEFAULT_TURN_SNAPSHOTS_MAX_BYTES,
    _FUZZY_GATEWAY_ERROR_REASONS,
    _JOB_SEQ,
    _QUOTA_NOTICE,
    _TERMINAL_PHASES,
    _classify_batch_exception,
    _now_beijing_str,
    _safe_fuzzy_error_message,
    format_fuzzy_matches,
    fuzzy_hit_matches_gold,
    validate_fuzzy_options,
)
from huaxia.batch_engine.job_attach import BatchJobAttachMixin
from huaxia.batch_engine.parsers import (
    GatewayFuzzyBatchParser,
    LocalFuzzyBatchParser,
    LocalPureRuleBatchParser,
    MoneyWorkflowParser,
    ReceiverReplayParser,
    WorkflowParser,
    _LocalDslClient,
)
from huaxia.batch_engine.records import (
    _compare,
    _fields,
    _mark,
    _plain,
    _review_spot,
    _row,
)
from huaxia.context_client import DifyContextClient, DifyRunError, is_dify_quota_exhausted
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.es_sync_fuzzy import ENABLED_ENTITY_TYPES, ENTITY_TYPE_LABELS
from huaxia.fuzzy_errors import fuzzy_error_response
from huaxia.identity import build_identity_profile_from_env
from huaxia.money_fields import MONEY_DOMAIN, money_detail
from huaxia.money_scoring import money_compare
from huaxia.persistence import MessageIdConflictError
from huaxia.terminal_messages import legacy_playback_message, playback_message
from huaxia.tester_batch_io import FUZZY_DOMAIN
from huaxia.tester_replay import workflow_error_id
from scripts.spot_eval.fields import message
from scripts.spot_eval.original import business_rows

_LOCAL_TZ = timezone(timedelta(hours=8))
_FULL_DATE_RE = re.compile(
    r'^(\d{4})[-/.](\d{1,2})[-/.](\d{1,2})(?:[T\s]+(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(?:([+-]\d{2}):?(\d{2})|(Z))?)?$'
)
_TIME_ONLY_RE = re.compile(r'^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(?:([+-]\d{2}):?(\d{2})|(Z))?$')


def _extract_row_base_date(rows_iter) -> str | None:
    best: tuple[int, int, int] | None = None
    for row in rows_iter:
        raw = str(row.get('time') or '').strip()
        m = _FULL_DATE_RE.match(raw)
        if not m:
            continue
        ymd = (int(m.group(1)), int(m.group(2)), int(m.group(3)))
        if best is None or ymd < best:
            best = ymd
    return f'{best[0]:04d}-{best[1]:02d}-{best[2]:02d}' if best is not None else None


def _row_time_sort_ms(raw, base_date: str | None) -> float:
    text = str(raw or '').strip()
    if not text:
        return float('inf')
    m = _FULL_DATE_RE.match(text)
    if m:
        y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
        hh = int(m.group(4) or 0)
        mm = int(m.group(5) or 0)
        ss = int(m.group(6) or 0)
        ms = int((m.group(7) or '')[:3].ljust(3, '0')) if m.group(7) else 0
        if m.group(10):
            tz = timezone.utc
        elif m.group(8):
            sign = -1 if m.group(8).startswith('-') else 1
            tz = timezone(timedelta(minutes=sign * (int(m.group(8)[1:]) * 60 + int(m.group(9) or 0))))
        else:
            tz = _LOCAL_TZ
        try:
            dt = datetime(y, mo, d, hh, mm, ss, ms * 1000, tzinfo=tz)
            return dt.timestamp() * 1000.0
        except ValueError:
            return float('inf')
    tm = _TIME_ONLY_RE.match(text)
    if tm:
        hh, mm, ss = int(tm.group(1)), int(tm.group(2)), int(tm.group(3) or 0)
        ms = int((tm.group(4) or '')[:3].ljust(3, '0')) if tm.group(4) else 0
        if base_date:
            y, mo, d = (int(p) for p in base_date.split('-'))
            if tm.group(7):
                tz = timezone.utc
            elif tm.group(5):
                sign = -1 if tm.group(5).startswith('-') else 1
                tz = timezone(timedelta(minutes=sign * (int(tm.group(5)[1:]) * 60 + int(tm.group(6) or 0))))
            else:
                tz = _LOCAL_TZ
            try:
                return datetime(y, mo, d, hh, mm, ss, ms * 1000, tzinfo=tz).timestamp() * 1000.0
            except ValueError:
                return float('inf')
        return (((hh * 60) + mm) * 60 + ss) * 1000.0 + ms
    try:
        dt = datetime.fromisoformat(text.replace('Z', '+00:00'))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=_LOCAL_TZ)
        return dt.timestamp() * 1000.0
    except ValueError:
        return float('inf')


class BatchJob(BatchJobAttachMixin):
    """支持跨会话并行、同会话严格 FIFO 串行，以及逐行评分容错与可选同会话错误阻断。"""

    def __init__(
        self,
        mode,
        items,
        *,
        domain='spot_bond',
        halt_session_on_error=None,
        max_snapshot_bytes=None,
        trader='',
        identity_profile=None,
        deal_condition_rule=None,
        filename: str = '',
        fuzzy_top_k: int = 5,
        fuzzy_entity_types=None,
        allow_dify_fallback: bool = False,
    ):
        time_mod = facade_attr('time', time)
        if domain == FUZZY_DOMAIN:
            fuzzy_top_k, fuzzy_entity_types = validate_fuzzy_options(fuzzy_top_k, fuzzy_entity_types)
        else:
            fuzzy_top_k = 5
            fuzzy_entity_types = list(ENABLED_ENTITY_TYPES)
        self.id = secrets.token_hex(16)
        self.phase, self.mode, self.error = 'ready', mode, ''
        self.domain = domain
        self.filename = str(filename or '').strip()
        self.fuzzy_top_k = fuzzy_top_k
        self.fuzzy_entity_types = list(fuzzy_entity_types)
        self.allow_dify_fallback = bool(allow_dify_fallback)
        self.degraded = False
        self.degraded_reason = ''
        self.degraded_at = ''
        self.degraded_rows = 0
        self._fallback_lock = threading.Lock()
        self._fallback_parser = None
        self._batch_permanent_fallback = False
        self._degraded_sessions: set[str] = set()
        self._consecutive_dify_failures = 0
        self._dify_cooldown_until = 0.0
        self._dify_probe_inflight = False
        self._dify_cooldown_threshold = max(2, int(os.environ.get('BATCH_DIFY_COOLDOWN_THRESHOLD') or 5))
        self._dify_cooldown_seconds = max(5.0, float(os.environ.get('BATCH_DIFY_COOLDOWN_SECONDS') or 60.0))
        self.created_seq = next(_JOB_SEQ)
        self.created_at = _now_beijing_str()
        self.started_at = ''
        self.finished_at = ''
        self._run_started_mono = None
        self._abort_event = threading.Event()
        self._stop_requested = False
        self.initial_mode = mode
        self.initial_items = deepcopy(items)
        self.trader = str(trader or '').strip()
        if domain == FUZZY_DOMAIN:
            self.identity_profile = None
        elif identity_profile is not None:
            self.identity_profile = deepcopy(identity_profile)
        elif any(k.startswith('OWN_') and str(v).strip() for k, v in os.environ.items()):
            self.identity_profile = build_identity_profile_from_env(os.environ, production_default_masks=True)
        else:
            self.identity_profile = None
        self.deal_condition_rule = validate_deal_condition_rule(
            deal_condition_rule if deal_condition_rule is not None else os.environ.get('REPO_DEAL_CONDITION_RULE')
        ) if domain == MONEY_DOMAIN else ''
        self.fields = money_detail if domain == MONEY_DOMAIN else _fields
        self.local_dsl = False
        self.engine = 'es_fuzzy' if domain == FUZZY_DOMAIN else 'dify'
        self.workflow_id = ''
        if halt_session_on_error is None:
            env_halt = os.environ.get('BATCH_HALT_SESSION_ON_ERROR', '').strip().lower()
            self.halt_session_on_error = env_halt in ('1', 'true', 'yes', 'on')
        else:
            self.halt_session_on_error = bool(halt_session_on_error)
        self._initial_halt_session_on_error = self.halt_session_on_error
        self._session_items_cache: dict[str, list[tuple[int, dict]]] | None = None
        self.items = items
        self.rows = {item['mid']: _row(item, item['mid'], domain=self.domain) for item in items}
        self.details = {}
        self.turn_snapshots = OrderedDict()
        self.turn_evidence = {}
        self.deal_revisions = {}
        self.receipt_confirmations = {}
        self._turn_snapshots_bytes = 0
        self._turn_snapshots_max_bytes = (
            max(1, int(max_snapshot_bytes))
            if max_snapshot_bytes is not None
            else _DEFAULT_TURN_SNAPSHOTS_MAX_BYTES
        )
        self._money_detail_index = {}
        self.receiver_replay = False
        self.session_count = len({item['session'] for item in items})
        if domain == MONEY_DOMAIN and mode == 'gold':
            for item in items:
                pending = _plain(item['gold'], missing=True, fields=self.fields)
                for detail in pending:
                    detail['status'] = 'pending'
                self.details[item['mid']] = pending
        self.results = {}
        self.business = {}
        self.run_ids = {}
        self.workflow_ids = {}
        self.skipped = 0
        self.used_llm = {}
        self.fuzzy_service = None
        self.totals = Counter(matched=len(items) if mode == 'gold' else 0)
        self.finished = self.failed = 0
        self.duration = self.elapsed = 0.0
        self.version = self.reset_version = 1
        self.log = deque(maxlen=4096)
        self.lock = threading.RLock()
        self.finished_event = threading.Event()
        self.last_access = time_mod.monotonic()
        self._row_budget = None

    def _update(self, key):
        self.version += 1
        self.log.append((self.version, key))

    def _grade(self, item, gold, records):
        if self.domain == MONEY_DOMAIN:
            return money_compare(gold, records)
        compare_fn = facade_attr('_compare', _compare)
        return compare_fn(item, gold, records, self.fuzzy_service, allow_local_parts=not self.receiver_replay)

    def _fuzzy_options_dict(self):
        return {
            'top_k': self.fuzzy_top_k,
            'entity_types': list(self.fuzzy_entity_types),
            'entity_type_labels': [ENTITY_TYPE_LABELS[t] for t in self.fuzzy_entity_types],
        }

    def _metrics(self, *, live_elapsed: bool = False):
        time_mod = facade_attr('time', time)
        n = self.finished + self.failed
        m = self.totals
        elapsed_val = (
            max(self.elapsed, time_mod.monotonic() - self._run_started_mono)
            if live_elapsed and self.phase in ('running', 'degraded_running') and self._run_started_mono is not None
            else self.elapsed
        )
        return {
            'total': len(self.items),
            'sessions': self.session_count,
            'completed': self.finished,
            'failed': self.failed,
            'skipped': self.skipped,
            'execution_failures': self.failed - self.skipped,
            'elapsed_ms': round(elapsed_val * 1000, 3),
            'average_ms': round(1000 * self.duration / (n - self.skipped), 3) if n > self.skipped else None,
            'accuracy': m['passed'] / m['graded'] if m['graded'] else None,
            'message_accuracy': m['passed_messages'] / m['graded_messages'] if m['graded_messages'] else None,
            'original_accuracy': m['original_passed'] / m['original_counted'] if m['original_counted'] else None,
            **({
                'bank_counted': m['bank_counted'],
                'bank_passed': m['bank_passed'],
                'bank_failed': m['bank_failed'],
                'bank_technical_failures': m['bank_technical_failures'],
                'bank_unparsed': m['bank_unparsed'],
                'bank_recovered': m['bank_recovered'],
                'bank_remaining': m['bank_remaining'],
                'bank_accuracy': m['bank_passed'] / m['bank_counted'] if m['bank_counted'] else None,
            } if m['bank_counted'] or m['bank_unparsed'] else {}),
            **{
                k: m[k]
                for k in (
                    'graded',
                    'passed',
                    'failed_details',
                    'graded_messages',
                    'passed_messages',
                    'matched',
                    'unlabeled',
                    'unparsed',
                    'excluded',
                    'original_counted',
                    'original_passed',
                    'original_excluded',
                )
            },
        }

    def _is_partial_degraded_locked(self) -> bool:
        if not self.degraded:
            return False
        if self._batch_permanent_fallback or self.engine == 'dsl_fallback':
            return False
        executed = self.finished + self.failed
        return self.degraded_rows > 0 and executed > self.degraded_rows

    def _row_matches_filter(self, row, filter_name):
        if filter_name == 'all':
            return True
        if filter_name == 'failed':
            return row.get('state') == 'failed' or row.get('verdict') == 'fail'
        if filter_name == 'passed':
            return row.get('verdict') == 'pass' or (self.mode != 'gold' and row.get('state') == 'done')
        if filter_name == 'pending':
            return row.get('state') in ('pending', 'running')
        if filter_name == 'skipped':
            return row.get('state') == 'skipped_after_error'
        return False

    def snapshot(self, since=None, *, page=None, page_size=None, filter=None):
        time_mod = facade_attr('time', time)
        paginated = page is not None or page_size is not None or filter is not None
        filter_norm = 'all'
        page_val = 1
        page_size_val = 100
        if paginated:
            filter_norm = 'all' if filter is None or str(filter).strip() == '' else str(filter).strip().lower()
            if filter_norm not in _BATCH_ROW_FILTERS:
                raise BatchError(400, '筛选参数无效，仅支持 all、failed、passed、pending、skipped。')
            if page is not None:
                if isinstance(page, bool) or not isinstance(page, int) or page < 1:
                    raise BatchError(400, '页码必须为正整数。')
                page_val = page
            if page_size is not None:
                if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= 1000:
                    raise BatchError(400, '每页条数须在 1 到 1000 之间。')
                page_size_val = page_size
        with self.lock:
            self.last_access = time_mod.monotonic()
            partial_degraded = self._is_partial_degraded_locked()
            common_meta = {
                'filename': self.filename,
                'created_at': self.created_at,
                'started_at': self.started_at,
                'finished_at': self.finished_at,
                'degraded': self.degraded,
                'partial_degraded': partial_degraded,
                'degraded_reason': self.degraded_reason,
                **({'degraded_at': self.degraded_at} if self.degraded_at else {}),
                **({'degraded_rows': self.degraded_rows, 'degraded_sessions': len(self._degraded_sessions)} if self.degraded else {}),
                **({'domain': self.domain} if self.domain in (MONEY_DOMAIN, FUZZY_DOMAIN) else {}),
                **({'fuzzy_options': self._fuzzy_options_dict()} if self.domain == FUZZY_DOMAIN else {}),
            }
            if paginated:
                if self.domain != FUZZY_DOMAIN:
                    base_date = _extract_row_base_date(self.rows.values())
                    ordered_rows = [
                        row for _, row in sorted(
                            enumerate(self.rows.values()),
                            key=lambda pair: (
                                1 if pair[1].get('state') == 'missing' else 0,
                                _row_time_sort_ms(pair[1].get('time'), base_date),
                                pair[1].get('source_order', pair[0]),
                                pair[0],
                            ),
                        )
                    ]
                else:
                    ordered_rows = list(self.rows.values())
                filtered = [row for row in ordered_rows if self._row_matches_filter(row, filter_norm)]
                total_filtered = len(filtered)
                total_pages = (total_filtered + page_size_val - 1) // page_size_val
                start = (page_val - 1) * page_size_val
                page_rows = [dict(row) for row in filtered[start:start + page_size_val]]
                return {
                    'id': self.id,
                    'phase': self.phase,
                    'mode': self.mode,
                    **common_meta,
                    'engine': self.engine,
                    **({'workflow_id': self.workflow_id} if self.workflow_id else {}),
                    'version': self.version,
                    'reset': True,
                    'rows': page_rows,
                    'pagination': {
                        'page': page_val,
                        'page_size': page_size_val,
                        'total_filtered': total_filtered,
                        'total_pages': total_pages,
                        'filter': filter_norm,
                    },
                    'metrics': self._metrics(),
                    'error': self.error,
                }
            reset = (
                since is None
                or not self.reset_version <= since <= self.version
                or since < self.version - len(self.log)
            )
            if not reset and since == self.version:
                keys = ()
            else:
                keys = self.rows if reset else dict.fromkeys(k for version, k in self.log if version > since and k)
            return {
                'id': self.id,
                'phase': self.phase,
                'mode': self.mode,
                **common_meta,
                'engine': self.engine,
                **({'workflow_id': self.workflow_id} if self.workflow_id else {}),
                'version': self.version,
                'reset': reset,
                'rows': [dict(self.rows[k]) for k in keys],
                'metrics': self._metrics(),
                'error': self.error,
            }

    def list_summary(self) -> dict:
        with self.lock:
            summary = {
                'id': self.id,
                'domain': self.domain,
                'task_type_label': TASK_TYPE_LABELS.get(self.domain, self.domain),
                'filename': self.filename,
                'mode': self.mode,
                'phase': self.phase,
                'degraded': self.degraded,
                'partial_degraded': self._is_partial_degraded_locked(),
                'degraded_reason': self.degraded_reason,
                **({'degraded_at': self.degraded_at} if self.degraded_at else {}),
                **({'degraded_rows': self.degraded_rows, 'degraded_sessions': len(self._degraded_sessions)} if self.degraded else {}),
                'created_at': self.created_at,
                'started_at': self.started_at,
                'finished_at': self.finished_at,
                'created_seq': self.created_seq,
                'version': self.version,
                'error': self.error,
                'metrics': self._metrics(live_elapsed=True),
            }
            if self.domain == FUZZY_DOMAIN:
                summary['fuzzy_options'] = self._fuzzy_options_dict()
            return summary

    def stop(self) -> dict:
        time_mod = facade_attr('time', time)
        with self.lock:
            self.last_access = time_mod.monotonic()
            if self.phase in _TERMINAL_PHASES:
                return self.snapshot()
            if self.phase == 'ready':
                self.phase = 'stopped'
                self.finished_at = _now_beijing_str()
                self.error = '任务已手动停止。'
                self._stop_requested = True
                self._abort_event.set()
                self.finished_event.set()
                self._update(None)
                return self.snapshot()
            self._stop_requested = True
            self._abort_event.set()
            self._update(None)
            return self.snapshot()

    def reset_for_rerun(self):
        time_mod = facade_attr('time', time)
        with self.lock:
            if self.phase in _ACTIVE_PHASES:
                raise BatchError(409, '任务正在执行中，请先停止后再重新执行。')
            if self.phase != 'ready' and not self.finished_event.is_set():
                raise BatchError(409, '上一轮任务正在清理资源，请稍后重试。')
            self.mode = self.initial_mode
            self.items = deepcopy(self.initial_items)
            self.halt_session_on_error = self._initial_halt_session_on_error
            self.receiver_replay = False
            self._session_items_cache = None
            self.rows = {item['mid']: _row(item, item['mid'], domain=self.domain) for item in self.items}
            self.details = {}
            if self.domain == MONEY_DOMAIN and self.mode == 'gold':
                for item in self.items:
                    pending = _plain(item['gold'], missing=True, fields=self.fields)
                    for detail in pending:
                        detail['status'] = 'pending'
                    self.details[item['mid']] = pending
            self.results = {}
            self.business = {}
            self.run_ids = {}
            self.workflow_ids = {}
            self.used_llm = {}
            self.turn_snapshots = OrderedDict()
            self.turn_evidence = {}
            self._turn_snapshots_bytes = 0
            self.deal_revisions = {}
            self.receipt_confirmations = {}
            self._money_detail_index = {}
            self.session_count = len({item['session'] for item in self.items})
            self.totals = Counter(matched=len(self.items) if self.mode == 'gold' else 0)
            self.finished = 0
            self.failed = 0
            self.skipped = 0
            self.duration = 0.0
            self.elapsed = 0.0
            self._run_started_mono = None
            self.error = ''
            self.started_at = ''
            self.finished_at = ''
            self.workflow_id = ''
            self.degraded = False
            self.degraded_reason = ''
            self.degraded_at = ''
            self.degraded_rows = 0
            self._fallback_parser = None
            self._batch_permanent_fallback = False
            self._degraded_sessions.clear()
            self._consecutive_dify_failures = 0
            self._dify_cooldown_until = 0.0
            self._dify_probe_inflight = False
            self.local_dsl = False
            self.engine = 'es_fuzzy' if self.domain == FUZZY_DOMAIN else 'dify'
            self._stop_requested = False
            self._abort_event = threading.Event()
            self.finished_event = threading.Event()
            self.phase = 'ready'
            self.version += 1
            self.reset_version = self.version
            self.log.clear()
            self.last_access = time_mod.monotonic()

    def mark_start_failed(self, exc):
        time_mod = facade_attr('time', time)
        with self.lock:
            now_str = _now_beijing_str()
            self.phase = 'failed'
            self.error = str(exc)
            self.started_at = self.started_at or now_str
            self.finished_at = now_str
            self.last_access = time_mod.monotonic()
            self.finished_event.set()
            self._update(None)

    def start(self, factory, serial):
        time_mod = facade_attr('time', time)
        # get() 返回后任务可能已被其他上传淘汰。按预算锁、任务锁的固定顺序
        # 核对注册并预留 starting，耗时的解析器初始化留在锁外。
        budget = self._row_budget
        with (budget.lock if budget is not None else nullcontext()), self.lock:
            if budget is not None and not budget.contains_job_locked(self):
                raise BatchError(404, '本批已失效，请重新上传。')
            self.last_access = time_mod.monotonic()
            if self.phase != 'ready':
                raise BatchError(409, '本批已开始，不能重复执行。')
            self.phase = 'starting'
        try:
            parser = factory()
        except Exception:
            with self.lock:
                if self._stop_requested:
                    self.phase = 'stopped'
                    self.finished_at = _now_beijing_str()
                    self.error = '任务已手动停止。'
                    self.finished_event.set()
                    self._update(None)
                else:
                    self.phase = 'ready'
            raise
        # 若并发执行信号量有空位则立即置为 running，否则先置为 queued，避免排队批次阻塞 BatchService.load。
        acquired_now = serial.acquire(blocking=False)
        aborted_before_start = False
        snap = None
        with self.lock:
            if self._stop_requested:
                self.phase = 'stopped'
                self.finished_at = _now_beijing_str()
                self.error = '任务已手动停止。'
                self.last_access = time_mod.monotonic()
                self.finished_event.set()
                self._update(None)
                if acquired_now:
                    serial.release()
                aborted_before_start = True
                snap = self.snapshot()
            else:
                self.receiver_replay = isinstance(parser, ReceiverReplayParser)
                if self.receiver_replay:
                    self.halt_session_on_error = True
                self.fuzzy_service = getattr(parser, 'fuzzy_service', None)
                self.local_dsl = isinstance(getattr(parser, 'client', None), _LocalDslClient)
                self.engine = 'es_fuzzy' if self.domain == FUZZY_DOMAIN else ('dsl' if self.local_dsl else 'dify')
                self.workflow_id = str(getattr(parser, 'workflow_id', '') or '')
                self.phase = 'running' if acquired_now else 'queued'
                self.last_access = time_mod.monotonic()
                self._update(None)
                try:
                    threading.Thread(
                        target=self._run,
                        args=(parser, serial, acquired_now),
                        name=self.domain + '-batch',
                        daemon=True,
                    ).start()
                except Exception:
                    self.phase = 'ready'
                    self._update(None)
                    if acquired_now:
                        serial.release()
                    raise
                return self.snapshot()
        if aborted_before_start:
            if callable(getattr(parser, 'close', None)):
                try:
                    parser.close()
                except Exception:
                    pass
            return snap

    def _run_one_fuzzy_item(self, parser, ordinal, item, start_t, fatal_holder=None):
        time_mod = facade_attr('time', time)
        if self._stop_requested or self._abort_event.is_set():
            return
        key = item['mid']
        with self.lock:
            if self._stop_requested or self._abort_event.is_set():
                return
            self.rows[key]['state'] = 'running'
            self._update(key)
        then = time_mod.monotonic()
        error = ''
        fatal = None
        matches: list[dict] = []
        es_result = None
        try:
            raw_res = parser(item['text'])
            if isinstance(raw_res, dict):
                raw_matches = raw_res.get('matches')
                if raw_matches is None:
                    raw_matches = []
                if not isinstance(raw_matches, list):
                    raise ValueError('模糊匹配返回格式无效')
                matches = list(raw_matches)[:self.fuzzy_top_k]
                es_result = dict(raw_res)
                es_result['matches'] = matches
                es_result['match_count'] = len(matches)
            elif isinstance(raw_res, list):
                matches = list(raw_res)[:self.fuzzy_top_k]
                es_result = {'text': item['text'], 'matches': matches, 'match_count': len(matches)}
            else:
                raise ValueError('模糊匹配返回格式无效')
        except (TypeError, KeyError, AttributeError, ZeroDivisionError, sqlite3.Error, BatchProgramError) as exc:
            logging.getLogger('huaxia.tester_batch').error(
                '[BATCH] id=%s domain=%s row=%d fuzzy_fatal_program_error=%s',
                self.id[:12], self.domain, ordinal, type(exc).__name__,
            )
            error = str(exc) if isinstance(exc, BatchProgramError) else '模糊匹配任务发生程序异常，批次已终止。'
            fatal = exc
            matches = []
            es_result = None
        except Exception as exc:  # noqa: BLE001
            logging.getLogger('huaxia.tester_batch').warning(
                '[BATCH] id=%s domain=%s row=%d fuzzy_exception=%s',
                self.id[:12], self.domain, ordinal, type(exc).__name__,
            )
            if isinstance(exc, (RuntimeError, BatchError)) and str(exc).strip():
                if isinstance(parser, (GatewayFuzzyBatchParser, LocalFuzzyBatchParser)) or isinstance(exc, BatchError):
                    error = str(exc).strip()
                else:
                    error = '模糊匹配执行失败'
            else:
                status, err_body = fuzzy_error_response(exc)
                error = _safe_fuzzy_error_message(status, err_body) if err_body.get('error') in _FUZZY_GATEWAY_ERROR_REASONS else '模糊匹配执行失败'
            matches = []
            es_result = None
        if fatal is not None:
            if fatal_holder is not None:
                with self.lock:
                    if fatal_holder[0] is None:
                        fatal_holder[0] = fatal
            self._abort_event.set()
        seconds = time_mod.monotonic() - then
        matched_text = format_fuzzy_matches(matches)
        match_count = len(matches)
        gold_text = str(item.get('gold_text') or '')
        local_totals = Counter()
        row_patch = {
            'state': 'failed' if error else 'done',
            'seconds': seconds,
            'error': error,
            'matched_text': matched_text,
            'match_count': match_count,
        }
        if self.mode == 'gold':
            passed = (not error) and fuzzy_hit_matches_gold(matches, gold_text)
            verdict = 'pass' if passed else 'fail'
            row_patch['verdict'] = verdict
            local_totals.update(
                graded=1,
                passed=int(passed),
                failed_details=int(not passed),
                graded_messages=1,
                passed_messages=int(passed),
            )
            detail_status = 'passed' if passed else 'failed'
        else:
            detail_status = 'raw'
        details = [{
            'status': detail_status,
            'gold_text': gold_text,
            'matched_text': matched_text,
            'match_count': match_count,
            'matches': matches,
        }]
        packed = None
        if es_result is not None:
            packed = zlib.compress(json.dumps(es_result, ensure_ascii=False, separators=(',', ':')).encode('utf-8'), 1)
        with self.lock:
            row = self.rows[key]
            self.results[key] = matches
            self.details[key] = details
            if packed is not None:
                self._store_fuzzy_snapshot(key, es_result, packed)
            row.update(row_patch)
            self.failed += int(bool(error))
            self.finished += int(not error)
            self.duration += seconds
            self.elapsed = time_mod.monotonic() - start_t
            self.totals.update(local_totals)
            self._update(key)

    def _run_fuzzy_items(self, parser, start, fatal_holder=None):
        max_workers = max(1, min(8, int(os.environ.get('BATCH_MAX_WORKERS') or 4)))
        parallel_safe = (
            isinstance(parser, (GatewayFuzzyBatchParser, LocalFuzzyBatchParser))
            and len(self.items) > 1
            and max_workers > 1
        )
        if parallel_safe:
            tpe_cls = facade_attr('ThreadPoolExecutor', ThreadPoolExecutor)
            with tpe_cls(
                max_workers=min(max_workers, len(self.items)),
                thread_name_prefix='es_fuzzy-item',
            ) as pool:
                futures = [
                    pool.submit(self._run_one_fuzzy_item, parser, ordinal, item, start, fatal_holder)
                    for ordinal, item in enumerate(self.items, 1)
                ]
                try:
                    for fut in futures:
                        fut.result()
                except BaseException:
                    self._abort_event.set()
                    raise
        else:
            for ordinal, item in enumerate(self.items, 1):
                if self._stop_requested or self._abort_event.is_set():
                    break
                self._run_one_fuzzy_item(parser, ordinal, item, start, fatal_holder)

    def _is_dify_parser(self, parser) -> bool:
        if isinstance(parser, ReceiverReplayParser):
            return True
        if isinstance(parser, (WorkflowParser, MoneyWorkflowParser)):
            client = getattr(parser, 'client', None)
            if isinstance(client, _LocalDslClient):
                return False
            dify_cls = facade_attr('DifyContextClient', DifyContextClient)
            if isinstance(dify_cls, type) and isinstance(client, dify_cls):
                return True
            if getattr(parser, '_owns_client', False):
                return True
        return False

    def _classify_dify_fallback_error(self, exc, parser) -> tuple[bool, str]:
        """判断异常是否属于 Dify 不通/执行失败（应降级本地纯规则），而非跑批自身代码/数据库错误或 409 配置变更冲突。"""
        if not self.allow_dify_fallback or self.domain == FUZZY_DOMAIN or not self._is_dify_parser(parser):
            return False, ''
        if isinstance(exc, (
            BatchProgramError,
            MessageIdConflictError,
            sqlite3.Error,
            KeyError,
            TypeError,
            AttributeError,
            ZeroDivisionError,
        )):
            return False, ''
        if isinstance(exc, DifyRunError):
            code_l = str(exc).strip().lower()
            if code_l in ('workflow_blocked', 'message_id_required'):
                return False, ''
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 工作流执行异常{diag_tag}'
        if isinstance(exc, (TimeoutError, ConnectionError, http.client.HTTPException, urllib.error.URLError, OSError)):
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 服务连接或响应异常{diag_tag}'
        if isinstance(exc, ValueError) and str(exc) in _BATCH_VALUE_CODES and str(exc) != 'workflow_blocked':
            _, _, _, _, diag_tag = _classify_batch_exception(exc)
            return True, f'Dify 工作流输出异常{diag_tag}'
        if isinstance(exc, BatchError):
            # 409（工作流版本/身份配置变更或重复消息冲突）绝不降级，必须中止批次并提示重导。
            if exc.status == 409:
                return False, ''
            if exc.status in (429, 502, 503, 504):
                return True, str(exc)
        return False, ''

    def _get_session_items(self, sess_key: str) -> list[tuple[int, dict]]:
        cache = self._session_items_cache
        if cache is None:
            with self._fallback_lock:
                cache = self._session_items_cache
                if cache is None:
                    grouped: dict[str, list[tuple[int, dict]]] = {}
                    for idx, it in enumerate(self.items, 1):
                        grouped.setdefault(it['session'], []).append((idx, it))
                    self._session_items_cache = grouped
                    cache = grouped
        return cache.get(sess_key, ())

    def _ensure_fallback_session_warmed(self, fb_parser: LocalPureRuleBatchParser, sess_key: str, before_ordinal: int) -> None:
        if callable(getattr(fb_parser, 'is_session_warmed', None)) and fb_parser.is_session_warmed(sess_key):
            return
        candidates = [it for idx, it in self._get_session_items(sess_key) if idx < before_ordinal]
        if not candidates:
            fb_parser.warmup_session(sess_key, [])
            return
        with self.lock:
            done_items = [it for it in candidates if self.rows[it['mid']]['state'] == 'done']
        prior_payloads = [fb_parser.build_payload(self.id, it) for it in done_items]
        fb_parser.warmup_session(sess_key, prior_payloads)

    def _select_fallback_before_call(self, sess_key: str) -> tuple[LocalPureRuleBatchParser | None, bool]:
        """按「批次永久降级 / 已降级会话 / 连续故障冷却窗口 / 冷却期满单探针恢复」决定本轮是否走本地纯规则。"""
        time_mod = facade_attr('time', time)
        with self._fallback_lock:
            fb = self._fallback_parser
            if self._batch_permanent_fallback and fb is not None:
                return fb, False
            if sess_key in self._degraded_sessions and fb is not None:
                return fb, False
            if self._dify_cooldown_until > 0.0 and fb is not None:
                if time_mod.monotonic() < self._dify_cooldown_until:
                    if sess_key:
                        self._degraded_sessions.add(sess_key)
                    return fb, False
                if self._dify_probe_inflight:
                    if sess_key:
                        self._degraded_sessions.add(sess_key)
                    return fb, False
                self._dify_probe_inflight = True
                return None, True
            return None, False

    def _record_dify_turn_success(self, *, is_probe: bool = False) -> None:
        recovered = False
        with self._fallback_lock:
            self._consecutive_dify_failures = 0
            if is_probe or self._dify_cooldown_until > 0.0:
                self._dify_cooldown_until = 0.0
                self._dify_probe_inflight = False
                recovered = True
            perm = self._batch_permanent_fallback
            deg_sessions = set(self._degraded_sessions)
        with self.lock:
            if not perm and self.phase == 'degraded_running':
                has_active_degraded = any(
                    self.rows[it['mid']]['state'] in ('pending', 'running')
                    for sk in deg_sessions
                    for _, it in self._get_session_items(sk)
                )
                if not has_active_degraded:
                    self.phase = 'running'
                    self._update(None)
        if recovered:
            logging.getLogger('huaxia.tester_batch').info(
                '[BATCH-FALLBACK] id=%s domain=%s dify probe succeeded -> resuming Dify execution',
                self.id[:12], self.domain,
            )

    def _release_dify_probe_if_needed(self, is_probe: bool) -> None:
        if not is_probe:
            return
        with self._fallback_lock:
            self._dify_probe_inflight = False

    def _activate_fallback_parser(
        self,
        primary_parser,
        reason: str,
        *,
        session_id: str | None = None,
        before_ordinal: int = 0,
        permanent: bool = False,
        is_probe: bool = False,
    ) -> LocalPureRuleBatchParser:
        time_mod = facade_attr('time', time)
        entered_cooldown = False
        consec = 0
        with self._fallback_lock:
            fb = self._fallback_parser
            if fb is None:
                fb_cls = facade_attr('LocalPureRuleBatchParser', LocalPureRuleBatchParser)
                fb = fb_cls(
                    self.domain,
                    identity_profile=self.identity_profile,
                    deal_condition_rule=self.deal_condition_rule,
                    gateway=getattr(primary_parser, 'gateway', None),
                    fuzzy_service=getattr(primary_parser, 'fuzzy_service', None),
                    started_day=getattr(self, 'started_day', ''),
                )
                self._fallback_parser = fb
            if permanent:
                self._batch_permanent_fallback = True
            else:
                if session_id:
                    self._degraded_sessions.add(session_id)
                self._consecutive_dify_failures += 1
                consec = self._consecutive_dify_failures
                if is_probe or self._consecutive_dify_failures >= self._dify_cooldown_threshold:
                    self._dify_cooldown_until = time_mod.monotonic() + self._dify_cooldown_seconds
                    self._dify_probe_inflight = False
                    entered_cooldown = True
            with self.lock:
                self.degraded = True
                self.degraded_reason = str(reason or 'Dify 执行异常，已切换本地纯规则降级执行')
                if not self.degraded_at:
                    self.degraded_at = _now_beijing_str()
                if permanent:
                    self.local_dsl = True
                    self.engine = 'dsl_fallback'
                    self.workflow_id = 'local-pure-rules'
                if self.phase == 'running':
                    self.phase = 'degraded_running'
                self._update(None)
        if entered_cooldown:
            logging.getLogger('huaxia.tester_batch').warning(
                '[BATCH-FALLBACK] id=%s domain=%s consecutive_dify_failures=%d -> cooldown %.0fs before Dify probe',
                self.id[:12], self.domain, consec, self._dify_cooldown_seconds,
            )
        if session_id:
            self._ensure_fallback_session_warmed(fb, session_id, before_ordinal)
        return fb

    def _run_one_item(self, parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions):
        time_mod = facade_attr('time', time)
        review_spot_fn = facade_attr('_review_spot', _review_spot)
        if abort_event.is_set() or self._stop_requested:
            return
        key = item['mid']
        sess_key = item['session']
        if sess_key in broken_sessions and self.halt_session_on_error:
            skip_err = '前序消息解析失败，同会话后续消息已跳过。'
            try:
                skip_details = (
                    self._grade(item, item['gold'], [])
                    if self.mode == 'gold' else _plain([], fields=self.fields)
                )
            except Exception as grade_exc:  # noqa: BLE001
                logging.getLogger('huaxia.tester_batch').warning(
                    '[BATCH] id=%s domain=%s mid=%s skip_grade_exception=%s',
                    self.id[:12], self.domain, key, type(grade_exc).__name__)
                skip_details = _plain([], fields=self.fields)
            skip_biz = [] if self.domain == 'spot_bond' else None
            skip_totals = Counter()
            skip_row_patch = {'state': 'skipped_after_error', 'seconds': 0.0, 'error': skip_err}
            if self.mode == 'gold':
                try:
                    _mark(skip_row_patch, skip_details, skip_totals)
                    if self.domain == 'spot_bond':
                        review_spot_fn(skip_row_patch, item, item, skip_biz, skip_totals)
                except Exception as rev_exc:  # noqa: BLE001
                    logging.getLogger('huaxia.tester_batch').warning(
                        '[BATCH] id=%s domain=%s mid=%s skip_review_exception=%s',
                        self.id[:12], self.domain, key, type(rev_exc).__name__)
            with self.lock:
                row = self.rows[key]
                self.results[key], self.run_ids[key] = [], ''
                self.details[key] = skip_details
                if self.domain == 'spot_bond':
                    self.business[key] = skip_biz
                row.update(skip_row_patch)
                self.totals.update(skip_totals)
                self.failed += 1
                self.skipped += 1
                self.elapsed = time_mod.monotonic() - start_t
                self._update(key)
            return
        with self.lock:
            if abort_event.is_set() or self._stop_requested:
                return
            self.rows[key]['state'] = 'running'
            self._update(key)
        # 原文与标注分开构造，解析器只能接触白名单中的对话元数据。
        if item.get('terminal'):
            msg = playback_message(item)
            msg['message_id'] = self.id + '-' + key
            if not self.receiver_replay:
                msg.update(message(
                    msg['message_id'], self.id + '-' + sess_key, item['sender'], item['our'], item['peer'],
                    item['direction'], item['time'], item['text'], item['seq'],
                    org=item.get('our_org') or msg.get('our_institution', ''),
                    peer_type=item.get('peer_type', ''), peer_org=item.get('peer_org', ''),
                ))
        elif self.receiver_replay:
            msg = legacy_playback_message(item, self.started_day)
            msg.update(session_id=sess_key, message_id=self.id + '-' + key)
        else:
            sent = item['direction'] == 'sent'
            our_org = item.get('sender_org' if sent else 'receiver_org', '') or ''
            peer_org = item.get('receiver_org' if sent else 'sender_org', '') or ''
            msg = message(
                self.id + '-' + key, self.id + '-' + sess_key, item['sender'], item['our'], item['peer'],
                item['direction'], item['time'], item['text'], item['seq'],
                org=our_org, peer_org=peer_org,
            )
        if not self.receiver_replay:
            if self.identity_profile is not None:
                msg['identity_profile'] = deepcopy(self.identity_profile)
            if self.domain == MONEY_DOMAIN and self.deal_condition_rule:
                msg['deal_condition_rule'] = self.deal_condition_rule
        if self.domain == 'spot_bond' and item.get('preceding_private_messages'):
            msg['preceding_private_messages'] = item['preceding_private_messages']
        if self.domain == MONEY_DOMAIN and 'reply_mid' in item:
            msg['reply_to_message_id'] = self.id + '-' + item['reply_mid']
            if 'reply_slot' in item:
                msg['target_ordinal'] = item['reply_slot']
        then = time_mod.monotonic()
        error = ''
        fatal = None
        rejected_workflow = ''
        is_blocked = False
        used_fallback = False
        fb_turn = None
        fb_active, is_dify_probe = self._select_fallback_before_call(sess_key)
        if fb_active is not None:
            try:
                self._ensure_fallback_session_warmed(fb_active, sess_key, ordinal)
                fb_msg = fb_active.build_payload(self.id, item)
                records, rid = fb_active(fb_msg)
                used_fallback = True
                fb_turn = fb_active.turn
            except Exception as fb_exc:  # noqa: BLE001 - 本地纯规则程序/代码/数据库异常须终止并置为已出错
                logging.getLogger('huaxia.tester_batch').error(
                    '[BATCH-FALLBACK] id=%s domain=%s row=%d local_rule_program_error=%s',
                    self.id[:12], self.domain, ordinal, type(fb_exc).__name__,
                )
                error = '本地纯规则降级执行发生程序异常，批次已终止。'
                fatal = fb_exc
                records, rid = [], ''
        else:
            try:
                if isinstance(parser, WorkflowParser) and item.get('prior_ticket'):
                    records, rid = parser(msg, prior_ticket=item['prior_ticket'])
                else:
                    records, rid = parser(msg)
                self._record_dify_turn_success(is_probe=is_dify_probe)
            except Exception as exc:  # noqa: BLE001
                is_dify_err, fb_reason = self._classify_dify_fallback_error(exc, parser)
                if is_dify_err:
                    logging.getLogger('huaxia.tester_batch').warning(
                        '[BATCH-FALLBACK] id=%s domain=%s row=%d session=%s dify_error=%s (%s) -> session fallback to local pure rules',
                        self.id[:12], self.domain, ordinal, sess_key, type(exc).__name__, fb_reason,
                    )
                    try:
                        fb = self._activate_fallback_parser(
                            parser, fb_reason, session_id=sess_key, before_ordinal=ordinal, is_probe=is_dify_probe,
                        )
                        fb_msg = fb.build_payload(self.id, item)
                        records, rid = fb(fb_msg)
                        used_fallback = True
                        fb_turn = fb.turn
                    except Exception as fb_exc:  # noqa: BLE001 - 降级初始化或纯规则程序出错必须置为已出错
                        logging.getLogger('huaxia.tester_batch').error(
                            '[BATCH-FALLBACK] id=%s domain=%s row=%d fallback_program_error=%s',
                            self.id[:12], self.domain, ordinal, type(fb_exc).__name__,
                        )
                        error = '本地纯规则降级执行发生程序异常，批次已终止。'
                        fatal = fb_exc
                        records, rid = [], ''
                else:
                    self._release_dify_probe_if_needed(is_dify_probe)
                    if isinstance(exc, BatchError):
                        if self.domain != MONEY_DOMAIN and not self.receiver_replay:
                            with self.lock:
                                if fatal_holder[0] is None:
                                    fatal_holder[0] = exc
                            abort_event.set()
                            return
                        # 资金跑批结算已发起消息的耗时和缺失标注，之后终止整个批次。
                        fatal, error = exc, str(exc)
                        rejected_workflow = workflow_error_id(getattr(exc, 'workflow_id', ''))
                        records, rid = [], workflow_error_id(getattr(exc, 'run_id', ''))
                    elif isinstance(exc, (OSError, http.client.HTTPException, DifyRunError, ValueError)):
                        rejected_workflow = workflow_error_id(getattr(exc, 'workflow_id', ''))
                        http_status, dify_code, run_id, category, diag_tag = _classify_batch_exception(exc)
                        logging.getLogger('huaxia.tester_batch').warning(
                            '[BATCH] id=%s domain=%s row=%d run_id=%s exception=%s http_status=%s dify_code=%s category=%s ms=%.1f',
                            self.id[:12], self.domain, ordinal, run_id, type(exc).__name__,
                            http_status or '-', dify_code or '-', category, (time_mod.monotonic() - then) * 1000)
                        is_blocked = category == 'workflow_blocked'
                        if is_blocked:
                            error = f'本条触发安全拦截{diag_tag}，同会话后续消息继续执行。'
                        else:
                            error = (
                                f'本条解析失败{diag_tag}，同会话后续消息将跳过。'
                                if self.halt_session_on_error
                                else f'本条解析失败{diag_tag}，后续消息沿用上一条成功状态。'
                            )
                        records, rid = [], ('' if run_id == '-' else run_id)
                        if not is_blocked:
                            broken_sessions.add(sess_key)
                        if is_dify_quota_exhausted(exc):
                            error = _QUOTA_NOTICE
                            fatal = BatchError(429, error)
                    else:
                        # 未预料的程序/代码/数据库异常（如 BatchProgramError / KeyError / TypeError / RuntimeError / sqlite3.Error / AttributeError）
                        # 立即标记批次程序出错并终止，避免误判为已完成。
                        logging.getLogger('huaxia.tester_batch').error(
                            '[BATCH] id=%s domain=%s row=%d fatal_program_error=%s',
                            self.id[:12], self.domain, ordinal, type(exc).__name__,
                        )
                        rejected_workflow = workflow_error_id(getattr(exc, 'workflow_id', ''))
                        error = str(exc) if isinstance(exc, BatchProgramError) else '跑批任务发生程序异常，批次已终止。'
                        fatal = exc
                        records, rid = [], workflow_error_id(getattr(exc, 'run_id', ''))
        if fatal is not None:
            # 先通知其他会话停止取新消息，再做失败行的评分和展示。已在途的消息照常结算。
            with self.lock:
                if fatal_holder[0] is None:
                    fatal_holder[0] = fatal
            abort_event.set()
        seconds = time_mod.monotonic() - then
        try:
            details = (
                self._grade(item, item['gold'], records)
                if self.mode == 'gold' else _plain(records, fields=self.fields)
            )
        except Exception as grade_exc:  # noqa: BLE001
            logging.getLogger('huaxia.tester_batch').warning(
                '[BATCH] id=%s domain=%s row=%d grade_exception=%s',
                self.id[:12], self.domain, ordinal, type(grade_exc).__name__)
            details = _plain(records, fields=self.fields)
            if not error:
                error = '本条核对评分异常，已保留实测解析记录。'
        if used_fallback:
            used_llm = False
            wf_id = 'local-pure-rules'
            turn_obj = fb_turn
            actual_biz = records if self.domain == 'spot_bond' else None
        else:
            used_llm = getattr(parser, 'last_used_llm', None)
            wf_id = str(getattr(parser, 'last_workflow_id', '') or '')
            turn_obj = parser.turn if self.receiver_replay else None
            biz_rows = getattr(parser, 'last_business_rows', None) if self.domain == 'spot_bond' else None
            actual_biz = (records if self.receiver_replay else (biz_rows if biz_rows is not None else business_rows({'records': records}))) if self.domain == 'spot_bond' else None
        # 只在详情请求时展开该轮，不把整个批次的业务快照加入每次轮询。
        packed = None
        if turn_obj is not None:
            packed = zlib.compress(json.dumps(turn_obj, ensure_ascii=False, separators=(',', ':')).encode(), 1)
        match_unavail = bool(getattr(self.fuzzy_service, 'unavailable', False)) if not used_fallback else False
        match_warn = getattr(self.fuzzy_service, 'match_warning', '') if match_unavail else ''
        # 评分与行方复核在锁外执行，避免大消息评分阻塞其他并发会话与状态轮询
        row_patch: dict = {'state': 'failed' if error else 'done', 'seconds': seconds, 'error': error}
        if is_blocked:
            row_patch['security_blocked'] = True
        if used_fallback:
            row_patch['degraded'] = True
        local_totals = Counter()
        if self.mode == 'gold':
            try:
                _mark(row_patch, details, local_totals)
                if self.domain == 'spot_bond':
                    review_spot_fn(row_patch, item, item, actual_biz, local_totals)
            except Exception as rev_exc:  # noqa: BLE001
                logging.getLogger('huaxia.tester_batch').warning(
                    '[BATCH] id=%s domain=%s row=%d review_exception=%s',
                    self.id[:12], self.domain, ordinal, type(rev_exc).__name__)
        with self.lock:
            row = self.rows[key]
            self.results[key], self.run_ids[key], self.details[key] = records, rid, details
            if packed and turn_obj is not None:
                self._store_turn(key, turn_obj, packed)
            if used_llm is not None:
                self.used_llm[key] = bool(used_llm)
                row['used_llm'] = bool(used_llm)
            if (rid and wf_id) or rejected_workflow or (used_fallback and wf_id):
                self.workflow_ids[key] = wf_id or rejected_workflow
            if wf_id and not self.workflow_id:
                self.workflow_id = wf_id
            if self.domain == 'spot_bond':
                self.business[key] = actual_biz
            row.update(row_patch)
            if match_unavail:
                row['warning'] = match_warn or '模糊匹配服务不可用，主数据未核实'
            self.failed += int(bool(error))
            self.finished += int(not error)
            if used_fallback:
                self.degraded_rows += 1
            self.duration += seconds
            self.elapsed = time_mod.monotonic() - start_t
            self.totals.update(local_totals)
            self._update(key)

    def _run_session_items(self, parser, session_entries, start_t, abort_event, fatal_holder):
        broken_sessions: set[str] = set()
        sess_key = session_entries[0][1]['session'] if session_entries else ''
        try:
            for ordinal, item in session_entries:
                if abort_event.is_set() or self._stop_requested:
                    return
                self._run_one_item(parser, ordinal, item, start_t, abort_event, fatal_holder, broken_sessions)
        finally:
            if sess_key and hasattr(parser, 'release_session'):
                parser.release_session(self.id + '-' + sess_key)

    def _finish_stopped_locked(self, start):
        time_mod = facade_attr('time', time)
        if start is not None:
            self.elapsed = time_mod.monotonic() - start
        self.phase = 'stopped'
        self.finished_at = _now_beijing_str()
        self.error = '任务已手动停止，已完成的结果仍可查看。'
        self.last_access = time_mod.monotonic()
        for key, row in self.rows.items():
            if row['state'] == 'running':
                row['state'] = 'pending'
                self._update(key)
        self._update(None)

    def _run(self, parser, serial, already_acquired=False):
        time_mod = facade_attr('time', time)
        dify_cls = facade_attr('DifyContextClient', DifyContextClient)
        run_finished_event = self.finished_event
        run_fuzzy = getattr(parser, 'fuzzy_service', None)
        is_receiver_replay = isinstance(parser, ReceiverReplayParser)
        held = bool(already_acquired)
        start = None
        try:
            while not held:
                if self._stop_requested or self._abort_event.is_set():
                    break
                try:
                    if serial.acquire(timeout=0.05):
                        held = True
                except TypeError:
                    serial.acquire()
                    held = True
            if self._stop_requested:
                with self.lock:
                    self._finish_stopped_locked(start)
                return
            start = time_mod.monotonic()
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                    return
                self.started_at = _now_beijing_str()
                self._run_started_mono = start
                if self.phase != 'running':
                    self.phase = 'running'
                    self._update(None)
                self.last_access = time_mod.monotonic()
            self.started_day = datetime.now(timezone(timedelta(hours=8))).date().isoformat()
            abort_event = self._abort_event
            fatal_holder: list[Exception | None] = [None]
            session_groups: OrderedDict[str, list[tuple[int, dict]]] = OrderedDict()
            if self.domain == FUZZY_DOMAIN:
                self._run_fuzzy_items(parser, start, fatal_holder)
            else:
                if self.receiver_replay:
                    try:
                        parser.begin(self.items)
                    except Exception as begin_exc:  # noqa: BLE001
                        is_dify_err, fb_reason = self._classify_dify_fallback_error(begin_exc, parser)
                        if not is_dify_err:
                            raise
                        logging.getLogger('huaxia.tester_batch').warning(
                            '[BATCH-FALLBACK] id=%s domain=%s begin failed (%s) -> switching to local pure rules',
                            self.id[:12], self.domain, fb_reason,
                        )
                        self._activate_fallback_parser(parser, fb_reason, permanent=True)
                # 仅在使用真实 Dify HTTP 客户端且存在多个独立会话时启用跨会话并发；单会话或测试桩严格按原表顺序串行。
                for ordinal, item in enumerate(self.items, 1):
                    session_groups.setdefault(item['session'], []).append((ordinal, item))
                with self._fallback_lock:
                    self._session_items_cache = dict(session_groups)
                max_workers = max(1, min(8, int(os.environ.get('BATCH_MAX_WORKERS') or 2)))
                raw_client = getattr(parser, 'client', None)
                is_real_dify = (
                    isinstance(dify_cls, type)
                    and isinstance(raw_client, dify_cls)
                    and not hasattr(raw_client, 'assert_called')
                )
                # 八列、无批注五列和按时间正序重排的旧五列带标注表均已按全局时间排序，不能按会话整段抢先发起。
                chronological = bool(
                    self.items and (
                        self.items[0].get('terminal')
                        or self.items[0].get('plain_five')
                        or self.items[0].get('chronological')
                    )
                )
                parallel_safe = (not chronological and len(session_groups) > 1 and max_workers > 1
                                 and (self.receiver_replay or
                                      (isinstance(parser, (WorkflowParser, MoneyWorkflowParser)) and is_real_dify)))
                if parallel_safe:
                    tpe_cls = facade_attr('ThreadPoolExecutor', ThreadPoolExecutor)
                    with tpe_cls(max_workers=min(max_workers, len(session_groups)), thread_name_prefix=f'{self.domain}-sess') as pool:
                        futures = [
                            pool.submit(self._run_session_items, parser, entries, start, abort_event, fatal_holder)
                            for entries in session_groups.values()
                        ]
                        try:
                            for fut in futures:
                                fut.result()
                        except BaseException:
                            abort_event.set()
                            raise
                else:
                    broken_sessions: set[str] = set()
                    seen_sessions: set[str] = set()
                    try:
                        for ordinal, item in enumerate(self.items, 1):
                            if abort_event.is_set() or self._stop_requested:
                                break
                            seen_sessions.add(item['session'])
                            self._run_one_item(parser, ordinal, item, start, abort_event, fatal_holder, broken_sessions)
                    finally:
                        if hasattr(parser, 'release_session'):
                            for sk in seen_sessions:
                                parser.release_session(self.id + '-' + sk)
            if fatal_holder[0] is not None and not self._stop_requested:
                raise fatal_holder[0]
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                elif (self.domain == FUZZY_DOMAIN and len(self.items) > 0
                      and self.finished == 0 and self.failed == len(self.items)):
                    first_err = next((r.get('error') for r in self.rows.values() if r.get('error')), '')
                    self.elapsed = time_mod.monotonic() - start
                    self.phase = 'failed'
                    self.finished_at = _now_beijing_str()
                    self.error = first_err or '模糊匹配服务不可用，全部语料匹配失败。'
                    self.last_access = time_mod.monotonic()
                    self._update(None)
                else:
                    executed = self.finished + self.failed
                    if (self.degraded and self.domain != FUZZY_DOMAIN
                            and (self._batch_permanent_fallback
                                 or (executed > 0 and self.degraded_rows >= executed))):
                        self.local_dsl = True
                        self.engine = 'dsl_fallback'
                        if not self.workflow_id:
                            self.workflow_id = 'local-pure-rules'
                    self.elapsed = time_mod.monotonic() - start
                    self.phase = 'completed'
                    self.finished_at = _now_beijing_str()
                    self.last_access = time_mod.monotonic()
                    self._update(None)
        except Exception as exc:  # noqa: BLE001 - 后台线程必须收口到终态，避免返回带语料的内部错误。
            logging.getLogger('huaxia.tester_batch').error(
                '[BATCH] id=%s domain=%s completed=%d failed=%d exception=%s',
                self.id[:12], self.domain, self.finished, self.failed, type(exc).__name__)
            with self.lock:
                if self._stop_requested:
                    self._finish_stopped_locked(start)
                else:
                    if start is not None:
                        self.elapsed = time_mod.monotonic() - start
                    self.phase = 'failed'
                    self.finished_at = _now_beijing_str()
                    self.last_access = time_mod.monotonic()
                    self.error = (
                        str(exc)
                        if isinstance(exc, (BatchError, BatchProgramError))
                        else '跑批任务发生程序异常，已完成的结果可以继续查看。'
                    )
                    for key, row in self.rows.items():
                        if row['state'] == 'running':
                            row.update(state='failed', error=self.error)
                            self.failed += 1
                            self._update(key)
                    self._update(None)
        finally:
            if is_receiver_replay:
                try:
                    parser.close()
                except Exception:
                    pass
            elif callable(getattr(parser, 'close', None)):
                try:
                    parser.close()
                except Exception:
                    pass
            with self._fallback_lock:
                fb_to_close = self._fallback_parser
                self._fallback_parser = None
            if fb_to_close is not None:
                try:
                    fb_to_close.close()
                except Exception:
                    pass
            if getattr(parser, '_owns_fuzzy_service', False):
                with self.lock:
                    if self.fuzzy_service is run_fuzzy:
                        self.fuzzy_service = None
            if held:
                serial.release()
            run_finished_event.set()
