"""Dify 1.18.x 可插拔瘦身仓储（同时覆盖 WorkflowRun 与 WorkflowNodeExecution）。

兼容 PostgreSQL / MySQL / OceanBase（DB_TYPE=postgresql|mysql|oceanbase）。

挂载方式（docker-compose）：
  volumes:
    - ./huaxia_slim_workflow_execution_repository.py:/app/api/core/repositories/huaxia_slim_workflow_execution_repository.py:ro
  environment / dify.env:
    CORE_WORKFLOW_EXECUTION_REPOSITORY=core.repositories.huaxia_slim_workflow_execution_repository.SlimSQLAlchemyWorkflowExecutionRepository
    CORE_WORKFLOW_NODE_EXECUTION_REPOSITORY=core.repositories.huaxia_slim_workflow_execution_repository.SlimSQLAlchemyWorkflowNodeExecutionRepository

核心优化收益：
1. WorkflowRun（workflow_runs）：
   - 剥离静态 2.4~5.7 MB 的 workflow_runs.graph JSON（置为 23 字节空图占位 '{"nodes":[],"edges":[]}'），
     直接跳过 Python json.dumps(graph) 序列化与数据库 TOAST/LONGTEXT 写盘；
   - 将 APP_RUN 的 RUNNING INSERT + SUCCEEDED UPDATE 合并为终态单次 INSERT（0 次 UPDATE），
     彻底消除 MySQL binlog_row_image=FULL 下的 2x 整行镜像放大与 PostgreSQL MVCC 死元组。
2. WorkflowNodeExecution（workflow_node_executions）：
   - 将每个节点默认的 3 事务（RUNNING INSERT + status UPDATE + save_execution_data UPDATE）合并为
     单次 INSERT（0 次 UPDATE、0 次预查询 SELECT）；
   - slim 模式下剥离纯透传节点（start/if-else/variable-aggregator/end）的重复大报文与成功 code 节点中的
     状态/结果大字段回显，100% 保留节点轨迹、耗时、全部 LLM 节点输入输出及所有失败节点完整现场；
   - 支持 llm_and_errors / errors_only 档位进一步将快路径节点写入降至 0 行。
"""
from __future__ import annotations

import json
import logging
import os
import threading
from collections.abc import Mapping, Sequence
from typing import Any

logger = logging.getLogger(__name__)

try:
    from sqlalchemy.exc import IntegrityError as _IntegrityError
except ImportError:  # 允许宿主机无 SQLAlchemy 依赖时独立运行单测
    class _IntegrityError(Exception):  # type: ignore[no-redef]
        pass

try:
    from core.repositories.sqlalchemy_workflow_execution_repository import (
        SQLAlchemyWorkflowExecutionRepository as _BaseWorkflowExecutionRepository,
    )
except ImportError:  # 允许在宿主机单元测试环境中独立导入校验
    class _BaseWorkflowExecutionRepository:  # type: ignore[no-redef]
        def _to_db_model(self, domain_model: Any) -> Any:
            raise NotImplementedError

        def save(self, execution: Any) -> None:
            raise NotImplementedError

try:
    from core.repositories.sqlalchemy_workflow_node_execution_repository import (
        SQLAlchemyWorkflowNodeExecutionRepository as _BaseWorkflowNodeExecutionRepository,
        _replace_or_append_offload,
    )
    from core.workflow.node_execution_process_data import keep_agent_and_tool_ids
    from models import WorkflowNodeExecutionTriggeredFrom
    from models.enums import ExecutionOffLoadType
except ImportError:  # 允许在宿主机单元测试环境中独立导入校验
    class _BaseWorkflowNodeExecutionRepository:  # type: ignore[no-redef]
        def _to_db_model(self, domain_model: Any) -> Any:
            raise NotImplementedError

        def _json_encode(self, values: Mapping[str, Any]) -> str:
            return json.dumps(values, ensure_ascii=False)

        def _truncate_and_upload(self, values: Any, execution_id: str, type_: Any) -> Any:
            return None

        def save(self, execution: Any) -> None:
            raise NotImplementedError

        def save_synchronously(self, execution: Any) -> None:
            raise NotImplementedError

        def save_many(self, executions: Sequence[Any]) -> None:
            raise NotImplementedError

        def save_execution_data(self, execution: Any) -> None:
            raise NotImplementedError

    def _replace_or_append_offload(offload_data: list[Any], offload: Any) -> list[Any]:  # type: ignore[misc]
        return [*offload_data, offload]

    def keep_agent_and_tool_ids(existing: Any, incoming: Any) -> Any:  # type: ignore[misc]
        return incoming

    class WorkflowNodeExecutionTriggeredFrom:  # type: ignore[no-redef]
        WORKFLOW_TOOL = 'workflow-tool'
        WORKFLOW_RUN = 'workflow-run'
        SINGLE_STEP = 'single-step'

    class ExecutionOffLoadType:  # type: ignore[no-redef]
        INPUTS = 'inputs'
        OUTPUTS = 'outputs'
        PROCESS_DATA = 'process_data'


SLIM_EMPTY_GRAPH_JSON = '{"nodes":[],"edges":[]}'

# 成功态纯透传/路由节点：完整入出参已在 workflow_runs.inputs / outputs 落库，无需在节点表重复写 4~6 遍。
PASS_THROUGH_NODE_TYPES = frozenset({'start', 'if-else', 'variable-aggregator', 'end'})

# llm_and_errors 模式下保留的关键节点类型。
KEY_NODE_TYPES = frozenset({'llm', 'agent', 'tool'})

# 成功态 code 节点中与 workflow_runs 重复的大型状态/结果字段（超过阈值仅留字节摘要，排查字段原样保留）。
ECHO_LARGE_KEYS = frozenset({
    'state_json',
    'history_json',
    'master_data_json',
    'security_base_state_json',
    'result_json',
    'quote_results_json',
    'current_results_json',
    'amendment_results_json',
    'deal_results_json',
    'business_records_json',
    'collateral_results_json',
    'message_analysis_json',
    'entity_lookup_requests_json',
})

ECHO_OMIT_THRESHOLD = 512


def _env_bool(name: str, default: bool = True) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in ('0', 'false', 'no', 'off', '')


def _enum_str(value: Any) -> str:
    if value is None:
        return ''
    inner = getattr(value, 'value', value)
    return str(inner).strip().lower()


def _strip_graph_enabled() -> bool:
    return _env_bool('HUAXIA_STRIP_WORKFLOW_RUN_GRAPH', True)


def _preserve_debug_graph_enabled() -> bool:
    return _env_bool('HUAXIA_PRESERVE_DEBUG_GRAPH', True)


def _defer_run_insert_enabled() -> bool:
    return _env_bool('HUAXIA_DEFER_RUNNING_WORKFLOW_INSERT', True)


def _node_execution_mode() -> str:
    mode = os.environ.get('HUAXIA_SLIM_NODE_EXECUTION_MODE', 'slim').strip().lower()
    if mode in ('slim', 'llm_and_errors', 'errors_only', 'coalesce_only', 'off'):
        return mode
    return 'slim'


def _strip_code_echo_enabled() -> bool:
    return _env_bool('HUAXIA_STRIP_CODE_STATE_ECHO', True)


class _GraphStrippedProxy:
    """只读代理：向父类 _to_db_model 暴露 graph=None，绝不原地修改 domain_model。"""

    __slots__ = ('_target',)

    def __init__(self, target: Any) -> None:
        self._target = target

    @property
    def graph(self) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)


class _NodePayloadClearedProxy:
    """只读代理：向父类 _to_db_model 暴露 inputs/outputs/process_data=None，跳过重复预序列化。"""

    __slots__ = ('_target',)

    def __init__(self, target: Any) -> None:
        self._target = target

    @property
    def inputs(self) -> None:
        return None

    @property
    def outputs(self) -> None:
        return None

    @property
    def process_data(self) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)


def _slim_code_mapping(mapping: Mapping[str, Any] | None) -> dict[str, Any] | None:
    """对 code 节点大字段回显做浅拷贝瘦身，绝不原地修改原字典。"""
    if mapping is None:
        return None
    if not isinstance(mapping, Mapping):
        return mapping  # type: ignore[return-value]
    slimmed: dict[str, Any] = {}
    for k, v in mapping.items():
        if k in ECHO_LARGE_KEYS and isinstance(v, str) and len(v) > ECHO_OMIT_THRESHOLD:
            slimmed[k] = f'<omitted:{len(v)} chars; see workflow_runs>'
        else:
            slimmed[k] = v
    return slimmed


class SlimSQLAlchemyWorkflowExecutionRepository(_BaseWorkflowExecutionRepository):
    """瘦身版 WorkflowRun 仓储：无副作用剥离 graph + 合并 RUNNING/终态为单次 INSERT（0 UPDATE）。"""

    def _ensure_slim_state(self) -> tuple[threading.Lock, dict[str, Any]]:
        lock = getattr(self, '_huaxia_lock', None)
        if lock is None:
            lock = threading.Lock()
            self._huaxia_lock = lock
        deferred = getattr(self, '_huaxia_deferred_running', None)
        if deferred is None:
            deferred = {}
            self._huaxia_deferred_running = deferred
        return lock, deferred

    def _should_strip_graph(self) -> bool:
        if not _strip_graph_enabled():
            return False
        triggered = _enum_str(getattr(self, '_triggered_from', None))
        if triggered == 'debugging' and _preserve_debug_graph_enabled():
            return False
        return True

    def _to_db_model(self, domain_model: Any) -> Any:
        if self._should_strip_graph():
            proxy = _GraphStrippedProxy(domain_model)
            db_model = super()._to_db_model(proxy)
            # 父类对 TimedWorkflowExecution 的 isinstance 判断在代理对象上为 False，
            # 未结束态若带有 accumulated_elapsed_time 时补齐等价 elapsed_time。
            if (
                getattr(domain_model, 'finished_at', None) is None
                and getattr(domain_model, 'accumulated_elapsed_time', None) is not None
            ):
                db_model.elapsed_time = getattr(domain_model, 'elapsed_time', 0)
            db_model.graph = SLIM_EMPTY_GRAPH_JSON
            return db_model
        return super()._to_db_model(domain_model)

    def save(self, execution: Any) -> None:
        triggered = _enum_str(getattr(self, '_triggered_from', None))
        status_val = _enum_str(getattr(execution, 'status', None))
        if _defer_run_insert_enabled() and triggered == 'app-run':
            lock, deferred = self._ensure_slim_state()
            exec_id = getattr(execution, 'id_', None)
            if status_val == 'running' and exec_id:
                with lock:
                    deferred[exec_id] = getattr(execution, 'started_at', None)
                return
            if exec_id:
                with lock:
                    started_at = deferred.pop(exec_id, None)
                if started_at is not None or (
                    exec_id not in getattr(self, '_execution_cache', {})
                    and status_val in ('succeeded', 'partial-succeeded', 'failed', 'stopped', 'paused')
                ):
                    db_model = self._to_db_model(execution)
                    if started_at is not None:
                        db_model.created_at = started_at
                    try:
                        with self._session_factory() as session:
                            session.add(db_model)
                            session.commit()
                        cache = getattr(self, '_execution_cache', None)
                        if isinstance(cache, dict):
                            cache[db_model.id] = db_model
                        return
                    except _IntegrityError:
                        logger.debug(
                            'SlimWorkflowExecutionRepository direct INSERT conflict for %s; falling back to merge',
                            exec_id,
                        )
        super().save(execution)


class SlimSQLAlchemyWorkflowNodeExecutionRepository(_BaseWorkflowNodeExecutionRepository):
    """瘦身版 WorkflowNodeExecution 仓储：合并单节点 3 次写事务为单次 INSERT（0 UPDATE）+ 按策略瘦身大字段。"""

    def _ensure_node_state(self) -> tuple[threading.Lock, set[str], set[str]]:
        lock = getattr(self, '_huaxia_node_lock', None)
        if lock is None:
            lock = threading.Lock()
            self._huaxia_node_lock = lock
        deferred = getattr(self, '_huaxia_deferred_node_ids', None)
        if deferred is None:
            deferred = set()
            self._huaxia_deferred_node_ids = deferred
        persisted = getattr(self, '_huaxia_persisted_node_ids', None)
        if persisted is None:
            persisted = set()
            self._huaxia_persisted_node_ids = persisted
        return lock, deferred, persisted

    def _is_slim_active(self) -> bool:
        if _node_execution_mode() == 'off':
            return False
        triggered = _enum_str(getattr(self, '_triggered_from', None))
        return triggered in ('workflow-run', 'workflow-tool')

    def for_workflow_tool(self, app_id: str) -> 'SlimSQLAlchemyWorkflowNodeExecutionRepository':
        return SlimSQLAlchemyWorkflowNodeExecutionRepository(
            session_factory=self._session_factory,
            tenant_id=self._tenant_id,
            user=self._user,
            app_id=app_id,
            triggered_from=WorkflowNodeExecutionTriggeredFrom.WORKFLOW_TOOL,
        )

    def save_synchronously(self, execution: Any) -> None:
        lock, deferred, persisted = self._ensure_node_state()
        with lock:
            deferred.discard(execution.id)
            persisted.add(execution.id)
        super().save_synchronously(execution)

    def save_many(self, executions: Sequence[Any]) -> None:
        lock, deferred, persisted = self._ensure_node_state()
        with lock:
            for item in executions:
                deferred.discard(item.id)
                persisted.add(item.id)
        super().save_many(executions)

    def save(self, execution: Any) -> None:
        if not self._is_slim_active():
            super().save(execution)
            return
        status_val = _enum_str(getattr(execution, 'status', None))
        lock, deferred, persisted = self._ensure_node_state()
        if status_val == 'running':
            with lock:
                if execution.id not in persisted:
                    deferred.add(execution.id)
                    return
        elif status_val in ('succeeded', 'failed', 'exception', 'retry'):
            # workflow_persistence.py 在 save() 后紧接着必调 save_execution_data()，合并为单次落库。
            with lock:
                if execution.id not in persisted:
                    deferred.add(execution.id)
                return
        super().save(execution)

    def _build_slim_payloads(
        self, execution: Any, status_val: str, mode: str
    ) -> tuple[Any, Any, Any, bool]:
        """返回 (inputs_val, outputs_val, process_val, was_slimmed)，绝不修改 execution 原属性。"""
        node_type = _enum_str(getattr(execution, 'node_type', None))
        if status_val == 'succeeded' and mode == 'slim':
            if node_type in PASS_THROUGH_NODE_TYPES:
                return {}, {}, None, True
            if node_type == 'code' and _strip_code_echo_enabled():
                return (
                    _slim_code_mapping(getattr(execution, 'inputs', None)),
                    _slim_code_mapping(getattr(execution, 'outputs', None)),
                    getattr(execution, 'process_data', None),
                    True,
                )
        return (
            getattr(execution, 'inputs', None),
            getattr(execution, 'outputs', None),
            getattr(execution, 'process_data', None),
            False,
        )

    def _populate_payload_fields(
        self,
        db_model: Any,
        execution: Any,
        inputs_val: Any,
        outputs_val: Any,
        process_val: Any,
        *,
        was_slimmed: bool,
    ) -> None:
        offload_data = list(getattr(db_model, 'offload_data', None) or [])

        if inputs_val is not None:
            if was_slimmed:
                db_model.inputs = self._json_encode(inputs_val)
            else:
                res = self._truncate_and_upload(inputs_val, execution.id, ExecutionOffLoadType.INPUTS)
                if res is not None:
                    db_model.inputs = self._json_encode(res.truncated_value)
                    execution.set_truncated_inputs(res.truncated_value)
                    offload_data = _replace_or_append_offload(offload_data, res.offload)
                else:
                    db_model.inputs = self._json_encode(inputs_val)
        else:
            db_model.inputs = None

        if outputs_val is not None:
            if was_slimmed:
                db_model.outputs = self._json_encode(outputs_val)
            else:
                res = self._truncate_and_upload(outputs_val, execution.id, ExecutionOffLoadType.OUTPUTS)
                if res is not None:
                    db_model.outputs = self._json_encode(res.truncated_value)
                    execution.set_truncated_outputs(res.truncated_value)
                    offload_data = _replace_or_append_offload(offload_data, res.offload)
                else:
                    db_model.outputs = self._json_encode(outputs_val)
        else:
            db_model.outputs = None

        existing_process = getattr(db_model, 'process_data_dict', None) if db_model.process_data else None
        merged_process = keep_agent_and_tool_ids(existing_process, process_val)
        if merged_process is not None:
            if was_slimmed:
                db_model.process_data = self._json_encode(merged_process)
            else:
                res = self._truncate_and_upload(merged_process, execution.id, ExecutionOffLoadType.PROCESS_DATA)
                if res is not None:
                    truncated_process = keep_agent_and_tool_ids(merged_process, res.truncated_value)
                    if truncated_process is None:
                        raise ValueError('truncated process data is unavailable')
                    db_model.process_data = self._json_encode(truncated_process)
                    execution.set_truncated_process_data(truncated_process)
                    offload_data = _replace_or_append_offload(offload_data, res.offload)
                else:
                    db_model.process_data = self._json_encode(merged_process)
        else:
            db_model.process_data = None

        if hasattr(db_model, 'offload_data'):
            db_model.offload_data = offload_data

    def _build_node_db_model(self, execution: Any) -> Any:
        proxy = _NodePayloadClearedProxy(execution)
        db_model = self._to_db_model(proxy)
        if hasattr(execution, 'triggered_from_workflow_id'):
            db_model.triggered_from_workflow_id = execution.triggered_from_workflow_id
        if hasattr(execution, 'triggered_from_node_execution_id'):
            db_model.triggered_from_node_execution_id = execution.triggered_from_node_execution_id
        return db_model

    def save_execution_data(self, execution: Any) -> None:
        if not self._is_slim_active():
            super().save_execution_data(execution)
            return

        mode = _node_execution_mode()
        status_val = _enum_str(getattr(execution, 'status', None))
        node_type = _enum_str(getattr(execution, 'node_type', None))
        lock, deferred, persisted = self._ensure_node_state()

        with lock:
            already_persisted = execution.id in persisted

        if status_val == 'succeeded' and not already_persisted:
            if mode == 'errors_only':
                with lock:
                    deferred.discard(execution.id)
                return
            if mode == 'llm_and_errors' and node_type not in KEY_NODE_TYPES:
                with lock:
                    deferred.discard(execution.id)
                return

        inputs_val, outputs_val, process_val, was_slimmed = self._build_slim_payloads(
            execution, status_val, mode
        )
        db_model = self._build_node_db_model(execution)
        self._populate_payload_fields(
            db_model, execution, inputs_val, outputs_val, process_val, was_slimmed=was_slimmed
        )

        if not already_persisted:
            try:
                with self._session_factory() as session:
                    session.add(db_model)
                    session.commit()
                with lock:
                    deferred.discard(execution.id)
                    persisted.add(execution.id)
                cache = getattr(self, '_node_execution_cache', None)
                if isinstance(cache, dict) and getattr(db_model, 'node_execution_id', None):
                    cache[db_model.node_execution_id] = db_model
                return
            except _IntegrityError:
                logger.debug(
                    'SlimWorkflowNodeExecutionRepository direct INSERT conflict for %s; falling back to merge',
                    execution.id,
                )

        # 已落库节点（如经历 RETRY 或 save_synchronously）：单次 merge 同步状态与载荷，避免 2 次 UPDATE。
        with self._session_factory() as session, session.begin():
            session.merge(db_model)
            session.flush()
        with lock:
            deferred.discard(execution.id)
            persisted.add(execution.id)
        cache = getattr(self, '_node_execution_cache', None)
        if isinstance(cache, dict) and getattr(db_model, 'node_execution_id', None):
            cache[db_model.node_execution_id] = db_model
