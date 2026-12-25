"""跑批跨业务域行数预算协调器（BatchRowBudget）与任务编排服务（BatchService）。"""

from __future__ import annotations

import inspect
import os
import threading
import time
from collections import OrderedDict

from huaxia.batch_engine._facade import facade_attr
from huaxia.batch_engine.errors import BatchError, _TERMINAL_PHASES, validate_fuzzy_options
from huaxia.batch_engine.job import BatchJob
from huaxia.batch_engine.parsers import (
    ReceiverReplayParser,
    _probe_gateway_replay,
    configured_fuzzy_parser,
    configured_parser,
)
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch_io import FUZZY_DOMAIN, import_fuzzy_workbook, import_workbook


class BatchRowBudget:
    """跨业务域共享的 Web 批次总行数预算与统一淘汰协调器。"""

    def __init__(self, max_total_rows: int | None = None):
        if max_total_rows is None:
            limit = max(1000, int(os.environ.get('BATCH_MAX_TOTAL_ROWS') or 100_000))
        else:
            limit = max(1, int(max_total_rows))
        self._max_total_rows = limit
        self.lock = threading.RLock()
        self._services: list[BatchService] = []

    @property
    def max_total_rows(self) -> int:
        return self._max_total_rows

    @max_total_rows.setter
    def max_total_rows(self, value: int) -> None:
        self._max_total_rows = max(1, int(value))

    def register(self, service: BatchService) -> None:
        with self.lock:
            if service not in self._services:
                self._services.append(service)

    def contains_job_locked(self, job: BatchJob) -> bool:
        return any(svc.jobs.get(job.id) is job for svc in self._services)

    def total_rows_locked(self) -> int:
        return sum(len(job.rows) for svc in self._services for job in svc.jobs.values())

    def pinned_rows_locked(self, *, exclude_job: BatchJob | None = None) -> int:
        return sum(
            len(job.rows)
            for svc in self._services
            for job in svc.jobs.values()
            if job is exclude_job or job.phase not in (*_TERMINAL_PHASES, 'ready')
        )

    def evict_expired_locked(self, *, exclude_job: BatchJob | None = None) -> None:
        time_mod = facade_attr('time', time)
        now = time_mod.monotonic()
        for svc in self._services:
            expired = [
                k for k, j in svc.jobs.items()
                if j is not exclude_job
                and j.phase in (*_TERMINAL_PHASES, 'ready')
                and (now - j.last_access) > svc.idle_ttl_seconds
            ]
            for k in expired:
                svc.jobs.pop(k, None)

    def _pick_evictable_locked(self, *, exclude_job: BatchJob | None = None):
        for phases in (_TERMINAL_PHASES, ('ready',)):
            best = None
            best_access = None
            for svc in self._services:
                for k, job in svc.jobs.items():
                    if job is exclude_job or job.phase not in phases:
                        continue
                    access = job.last_access
                    if best is None or access < best_access:
                        best = (svc, k)
                        best_access = access
            if best is not None:
                return best
        return None

    def list_tasks(self) -> list[dict]:
        with self.lock:
            self.evict_expired_locked()
            tasks = [
                job.list_summary()
                for svc in self._services
                for job in svc.jobs.values()
            ]
        tasks.sort(key=lambda item: item.get('created_seq', 0), reverse=True)
        return tasks

    def ensure_capacity_locked(self, incoming_rows: int, *, exclude_job: BatchJob | None = None) -> None:
        self.evict_expired_locked(exclude_job=exclude_job)
        if self.pinned_rows_locked(exclude_job=exclude_job) + incoming_rows > self._max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._max_total_rows} 行），请等待现有批次完成后再试。',
            )
        while self.total_rows_locked() + incoming_rows > self._max_total_rows:
            victim = self._pick_evictable_locked(exclude_job=exclude_job)
            if victim is None:
                break
            victim_svc, victim_key = victim
            victim_svc.jobs.pop(victim_key, None)
        if self.total_rows_locked() + incoming_rows > self._max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._max_total_rows} 行），请等待现有批次完成后再试。',
            )


class BatchService:
    def __init__(
        self,
        parser_factory=None,
        limit=32,
        *,
        domain='spot_bond',
        max_concurrent=None,
        halt_session_on_error=None,
        row_budget: BatchRowBudget | None = None,
        max_total_rows: int | None = None,
        replay_gateway=None,
        allow_dify_fallback: bool = True,
    ):
        self.domain = domain
        self.replay_gateway = replay_gateway
        self.allow_dify_fallback = bool(allow_dify_fallback)
        self._has_custom_factory = parser_factory is not None
        if parser_factory is not None:
            self.factory = parser_factory
        elif domain == FUZZY_DOMAIN:
            self.factory = lambda: facade_attr('configured_fuzzy_parser', configured_fuzzy_parser)(
                tester_gateway=self.replay_gateway,
            )
        else:
            self.factory = lambda: facade_attr('configured_parser', configured_parser)(domain=domain)
        self.limit = limit
        self.halt_session_on_error = halt_session_on_error
        self.jobs = OrderedDict()
        self._row_budget = row_budget if row_budget is not None else BatchRowBudget(max_total_rows=max_total_rows)
        self.lock = self._row_budget.lock
        conc = max_concurrent if max_concurrent is not None else int(os.environ.get('BATCH_MAX_CONCURRENT_JOBS') or 2)
        self.serial = threading.Semaphore(max(1, conc))
        self.idle_ttl_seconds = max(60.0, float(os.environ.get('BATCH_IDLE_TTL_SECONDS') or 1800))
        self._row_budget.register(self)

    @property
    def max_total_rows(self) -> int:
        return self._row_budget.max_total_rows

    @max_total_rows.setter
    def max_total_rows(self, value: int) -> None:
        self._row_budget.max_total_rows = value

    def _evict_expired_locked(self):
        self._row_budget.evict_expired_locked()

    def _evict_for_capacity_locked(self, incoming_rows: int):
        if incoming_rows > self._row_budget.max_total_rows:
            raise BatchError(
                400,
                f'单批消息行数（{incoming_rows}）超过系统允许的总行数上限（{self._row_budget.max_total_rows}），请拆分后再导入。',
            )
        self._row_budget.evict_expired_locked()
        active_slots = sum(1 for j in self.jobs.values() if j.phase not in (*_TERMINAL_PHASES, 'ready'))
        if active_slots >= self.limit:
            raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
        if self._row_budget.pinned_rows_locked() + incoming_rows > self._row_budget.max_total_rows:
            raise BatchError(
                409,
                f'当前运行中或排队批次已占用过多行数，暂无法容纳新增 {incoming_rows} 行（总上限 {self._row_budget.max_total_rows} 行），请等待现有批次完成后再试。',
            )
        while len(self.jobs) >= self.limit:
            # 优先淘汰本域已完成/已失败/已停止/未开始批次，仅当所有槽位均在真实运行或排队时才报 409。
            key = next((k for k, prior in self.jobs.items() if prior.phase in _TERMINAL_PHASES), None)
            if key is None:
                key = next((k for k, prior in self.jobs.items() if prior.phase == 'ready'), None)
            if key is None:
                raise BatchError(409, '现有测试批次都在执行，请稍后再试。')
            self.jobs.pop(key)
        self._row_budget.ensure_capacity_locked(incoming_rows)
        if len(self.jobs) >= self.limit:
            raise BatchError(409, '现有测试批次都在执行，请稍后再试。')

    def load(
        self,
        filename,
        data,
        mode='auto',
        trader='',
        *,
        identity_profile=None,
        deal_condition_rule=None,
        top_k=5,
        entity_types=None,
    ):
        if self.domain == FUZZY_DOMAIN:
            k, types = validate_fuzzy_options(top_k, entity_types)
            import_fuzzy_fn = facade_attr('import_fuzzy_workbook', import_fuzzy_workbook)
            return self.register(
                *import_fuzzy_fn(filename, data, mode=mode),
                filename=filename,
                fuzzy_top_k=k,
                fuzzy_entity_types=types,
            )
        import_wb_fn = facade_attr('import_workbook', import_workbook)
        return self.register(
            *import_wb_fn(
                filename, data, mode=mode, trader=trader, domain=self.domain, identity_profile=identity_profile,
            ),
            trader=trader,
            identity_profile=identity_profile,
            deal_condition_rule=deal_condition_rule,
            filename=filename,
        )

    def register(
        self,
        mode,
        items,
        *,
        trader='',
        identity_profile=None,
        deal_condition_rule=None,
        filename='',
        fuzzy_top_k=5,
        fuzzy_entity_types=None,
    ):
        job_cls = facade_attr('BatchJob', BatchJob)
        job = job_cls(
            mode,
            items,
            domain=self.domain,
            halt_session_on_error=self.halt_session_on_error,
            trader=trader,
            identity_profile=identity_profile,
            deal_condition_rule=deal_condition_rule,
            filename=filename,
            fuzzy_top_k=fuzzy_top_k,
            fuzzy_entity_types=fuzzy_entity_types,
            allow_dify_fallback=self.allow_dify_fallback,
        )
        job._row_budget = self._row_budget
        with self.lock:
            self._evict_for_capacity_locked(len(job.rows))
            self.jobs[job.id] = job
        return job.snapshot()

    def get(self, ident):
        time_mod = facade_attr('time', time)
        with self.lock:
            self._evict_expired_locked()
            if ident not in self.jobs:
                raise BatchError(404, '本批已失效，请重新上传。')
            self.jobs.move_to_end(ident)
            job = self.jobs[ident]
            job.last_access = time_mod.monotonic()
            if job._row_budget is None:
                job._row_budget = self._row_budget
            return job

    def _fuzzy_factory_for_job(self, job):
        if not self._has_custom_factory:
            return lambda: facade_attr('configured_fuzzy_parser', configured_fuzzy_parser)(
                tester_gateway=self.replay_gateway,
                top_k=job.fuzzy_top_k,
                entity_types=job.fuzzy_entity_types,
            )
        factory = self.factory
        try:
            params = inspect.signature(factory).parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            kwargs = {}
            if has_var_kw or 'top_k' in params:
                kwargs['top_k'] = job.fuzzy_top_k
            if has_var_kw or 'entity_types' in params:
                kwargs['entity_types'] = list(job.fuzzy_entity_types)
            if kwargs:
                return lambda: factory(**kwargs)
        except (TypeError, ValueError):
            pass
        return factory

    def start(self, ident):
        job = self.get(ident)
        if self.domain == FUZZY_DOMAIN:
            return job.start(self._fuzzy_factory_for_job(job), self.serial)
        gateway = self.replay_gateway
        standalone_url_key = 'MSG_TESTER_MONEY_BATCH_DIFY_URL' if self.domain == MONEY_DOMAIN else 'MSG_TESTER_BATCH_DIFY_URL'
        has_standalone_dify = bool(os.environ.get(standalone_url_key, '').strip())
        probe_fn = facade_attr('_probe_gateway_replay', _probe_gateway_replay)
        if gateway is not None and (
            job.items[0].get('terminal')
            or probe_fn(gateway)
            or (self.allow_dify_fallback and not has_standalone_dify)
        ):
            replay_cls = facade_attr('ReceiverReplayParser', ReceiverReplayParser)
            return job.start(lambda: replay_cls(gateway, self.domain), self.serial)
        return job.start(self.factory, self.serial)

    def stop(self, ident):
        job = self.get(ident)
        return job.stop()

    def rerun(self, ident, *, capture_start_error=True):
        job = self.get(ident)
        job.reset_for_rerun()
        try:
            return self.start(ident)
        except BatchError as exc:
            if capture_start_error and exc.status != 409:
                job.mark_start_failed(exc)
                return job.snapshot()
            raise
