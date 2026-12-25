"""华夏理财（现券 + 资金）统一关系型数据库持久化层（MySQL 8 InnoDB + SQLite 3 WAL 双引擎）。

核心职责：
1. 彻底消除原 `msg_receiver_service` 纯内存 `OrderedDict` 重启丢状态、LRU 淘汰丢上下文及无法多实例共享的问题；
2. 统一支持生产环境 MySQL 8 / OceanBase MySQL 模式（`DB_BACKEND=mysql`，基于 `PyMySQL` 连接池与 InnoDB 事务）
   与本地开发/离线测试环境 SQLite 3（`DB_BACKEND=sqlite`，纯标准库 WAL 模式零外部依赖即开即用）；
3. 单事务原子持久化：
   - `hx_sessions`：会话元数据、最新 `state`、历史对话窗口、资金跨零点按业务日状态桶 `states_by_date` 与 `session_epoch`；
   - `hx_messages`：逐轮原始消息、不可变哈希（防篡改 409）、`ui_view` 快照与引擎输出；
   - `hx_inquiries` / `hx_inquiry_revisions`：结构化询价单/成交单要素落库与每次改价改量版本轨迹；
   - `hx_qidian_batches` / `hx_qidian_messages` / `hx_collector_sources`：企点/QTrade 批次幂等账本、异步消费队列与席位心跳/域路由；
   - `hx_downstream_outbox`：多路由（现券三路 + 可选资金路由）事务级 Outbox 投递表，支持指数退避重试、会话级保序投递、死信队列与手工补偿重推；
   - `hx_runtime_configs`：工作流、下游端点与席位域路由配置的数据库持久化。
"""
from __future__ import annotations

import base64
from collections import OrderedDict
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import importlib
import json
import os
from pathlib import Path
import queue
import re
import sqlite3
import sys
import threading
import time
import uuid

import types

# 注：以下两个纯函数保留在门面顶层，供 scripts/build_context_workflow.py 静态 AST 内联提取。
def merge_inquiry_results(*groups) -> dict[str, dict]:
    """按完整编号保留首见顺序。高版本整体替换，同版本用后一个快照补全并覆盖。"""
    merged: dict[str, dict] = {}
    versions: dict[str, int] = {}
    for group in groups:
        for item in group or ():
            if not isinstance(item, dict) or item.get('deal_id'):
                continue
            iid = str(item.get('inquiry_id') or '').strip()
            if not iid:
                continue
            raw_version = str(item.get('version', 1)).strip()
            version = int(raw_version) if raw_version.isdecimal() and len(raw_version) <= 19 else 0
            if version > 2**63 - 1:  # SQLite INTEGER 上限
                version = 0
            if version < versions.get(iid, 0):
                continue
            row = dict(item, inquiry_id=iid, version=version or 1)
            if version == versions.get(iid):
                old = merged[iid]
                # 旧版报文将业务字段平铺，当前报文将其放在 fields 中。只在同版间合并，
                # 避免把旧版已清空的值复原。0、False 和显式空列表均为有效值。
                row = {**old, **{k: v for k, v in row.items() if v is not None and v != ''}}
                old_fields = old['fields'] if isinstance(old.get('fields'), dict) else {}
                new_fields = item['fields'] if isinstance(item.get('fields'), dict) else {}
                if old_fields or new_fields:
                    fields = dict(old_fields)
                    for key in old_fields.keys() | new_fields.keys():
                        value = new_fields.get(key, item.get(key))
                        if value is not None and value != '':
                            fields[key] = value
                    row['fields'] = fields
            merged[iid] = row
            versions[iid] = version
    return merged


def inquiry_turn_status(item: dict, result: dict, mid: str) -> bool | None:
    """区分本轮涉及、已知历史和缺少来源的旧快照，不按默认主卡推断。"""
    if result.get('message_intents') == ['DUPLICATE_IGNORED']:
        return False
    iid = item.get('inquiry_id')
    updated = str(item.get('updated_message_id') or '')
    if mid and mid in (updated, str(item.get('created_message_id') or '')):
        return True
    for group in ('changes', 'amendment_results'):
        for event in result.get(group) or ():
            if not isinstance(event, dict) or str(event.get('event_type') or '').upper() in ('ACK', 'NOOP'):
                continue
            if iid in (event.get('inquiry_id'), event.get('target_id')):
                return True
    intents = result.get('message_intents') or []
    if intents and set(intents) <= {'CHAT', 'ACK', 'IGNORE', 'DUPLICATE_IGNORED', 'NOOP', 'OTHER'}:
        return False
    analysis = result.get('message_analysis') if isinstance(result.get('message_analysis'), dict) else {}
    target = analysis.get('target_quote_id')
    if iid in (analysis.get('target_inquiry_ids') or ()) or (
        target and target in (iid, item.get('quote_id'), item.get('business_quote_id'))
    ):
        return True
    return False if updated and mid else None


from huaxia.persistence_store import (
    errors as _mod_errors,
    inquiries as _mod_inquiries,
    mysql_driver as _mod_mysql_driver,
    repo_admin as _mod_repo_admin,
    repo_ingress as _mod_repo_ingress,
    repo_outbox as _mod_repo_outbox,
    repo_sessions as _mod_repo_sessions,
    schema as _mod_schema,
    sqlite_driver as _mod_sqlite_driver,
)
from huaxia.persistence_store.errors import (
    MYSQL_SCHEMA_PATH,
    ROOT,
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    _IMMUTABLE_BASE,
    _IMMUTABLE_REFERENCES,
    _VENDOR_DIR,
    _immutable_digest,
    _immutable_evidence,
    _json_dumps,
    _json_loads,
    _resolve_mysql_schema_path,
    apply_turn_review,
    compute_immutable_message_sha256,
    epoch_ms_now,
    image_meta_from_payload,
    legacy_message_digests,
    make_image_key,
    make_message_key,
    make_scope_key,
    utc_now_iso,
)
from huaxia.persistence_store.inquiries import _extract_structured_inquiries
from huaxia.persistence_store.mysql_driver import (
    _MySQLCursorAdapter,
    _MySQLDriver,
    parse_mysql_options_from_env,
    parse_mysql_server_version,
    supports_mysql_odku_row_alias,
)
from huaxia.persistence_store.repo_admin import AdminRepositoryMixin
from huaxia.persistence_store.repo_ingress import IngressRepositoryMixin
from huaxia.persistence_store.repo_outbox import OutboxRepositoryMixin
from huaxia.persistence_store.repo_sessions import SessionRepositoryMixin
from huaxia.persistence_store.schema import (
    ALL_UNIFIED_TABLES,
    LEGACY_QUOTA_MARKER,
    LEGACY_QUOTA_PENDING,
    LEGACY_SCOPE_COLUMN_DDL,
    REQUIRED_QUEUE_INDEXES,
    REQUIRED_TABLE_COLUMNS,
    SCHEMA_COLUMN_MIGRATIONS,
    SCHEMA_INDEX_MIGRATIONS,
    SQLITE_SCHEMA_DDL,
    UNIQUE_SCOPE_INDEX_DDL,
)
from huaxia.persistence_store.sqlite_driver import (
    _SQLiteCursorAdapter,
    _SQLiteDriver,
    _TracedSQLiteConnection,
)


class UnifiedRelationalStore(
    AdminRepositoryMixin,
    SessionRepositoryMixin,
    IngressRepositoryMixin,
    OutboxRepositoryMixin,
):
    """支持 SQLite WAL 与 MySQL 8 InnoDB 的统一持久化仓储。"""

    def __init__(self, driver: _SQLiteDriver | _MySQLDriver, *, auto_init: bool = True) -> None:
        self._driver = driver
        if auto_init:
            try:
                self.init_schema()
            except BaseException:
                self.close()
                raise

    @classmethod
    def from_sqlite(cls, db_path: str | Path = ':memory:', *, auto_init: bool = True) -> UnifiedRelationalStore:
        return cls(_SQLiteDriver(db_path), auto_init=auto_init)

    @classmethod
    def from_mysql(
        cls,
        mysql_options: dict | None = None,
        *,
        connection_factory=None,
        pool_size: int = 12,
        auto_init: bool = True,
        ping_idle_seconds: float | None = None,
    ) -> UnifiedRelationalStore:
        opts = mysql_options if mysql_options is not None else parse_mysql_options_from_env()
        return cls(
            _MySQLDriver(
                opts,
                connection_factory=connection_factory,
                pool_size=pool_size,
                ping_idle_seconds=ping_idle_seconds,
            ),
            auto_init=auto_init,
        )

    @property
    def dialect(self) -> str:
        return self._driver.dialect

    @property
    def target_url(self) -> str:
        return self._driver.display_target()



def build_relational_store_from_env(
    *,
    default_data_dir: Path | None = None,
    environ: dict[str, str] | None = None,
) -> UnifiedRelationalStore | None:
    """根据环境变量创建统一数据库实例：
    - `DB_BACKEND=none`   : 禁用数据库（纯内存兼容模式）
    - `DB_BACKEND=memory` : SQLite 内存库
    - `DB_BACKEND=mysql`  : MySQL 8 / OceanBase MySQL 模式
    - `DB_BACKEND=sqlite` : SQLite 3 WAL 文件库
    - `DB_BACKEND=auto`   : 若配置了 `MYSQL_HOST` 则启用 MySQL，否则自动启用 `<DATA_DIR>/huaxia_parse.sqlite3`
    """
    env = environ if environ is not None else os.environ
    backend = (env.get('DB_BACKEND') or 'auto').strip().lower()
    auto_init = (env.get('DB_AUTO_MIGRATE') or 'true').strip().lower() not in ('0', 'false', 'no')

    if backend in ('none', 'off', 'disabled'):
        return None
    if backend == 'memory':
        return UnifiedRelationalStore.from_sqlite(':memory:', auto_init=auto_init)
    if backend == 'mysql' or (backend == 'auto' and (env.get('MYSQL_HOST') or '').strip()):
        opts = parse_mysql_options_from_env(env)
        pool_sz = max(2, int(env.get('MYSQL_POOL_SIZE') or '12'))
        return UnifiedRelationalStore.from_mysql(opts, pool_size=pool_sz, auto_init=auto_init)
    if backend in ('sqlite', 'auto'):
        raw_sqlite = (env.get('SQLITE_DB_PATH') or env.get('MSG_RECEIVER_DB_PATH') or '').strip()
        if raw_sqlite:
            db_path = Path(raw_sqlite) if (raw_sqlite == ':memory:' or Path(raw_sqlite).is_absolute()) else (ROOT / raw_sqlite)
        else:
            base_dir = default_data_dir or (ROOT / 'outputs' / 'msg_receiver_runtime')
            db_path = Path(base_dir) / 'huaxia_parse.sqlite3'
        return UnifiedRelationalStore.from_sqlite(db_path, auto_init=auto_init)
    raise ValueError(f'UNSUPPORTED_DB_BACKEND:{backend}')


_SUBMODULES = (
    _mod_errors,
    _mod_schema,
    _mod_sqlite_driver,
    _mod_mysql_driver,
    _mod_inquiries,
    _mod_repo_admin,
    _mod_repo_sessions,
    _mod_repo_ingress,
    _mod_repo_outbox,
)


class _SyncedFacadeModule(types.ModuleType):
    """将对门面属性的 monkeypatch / unittest.mock.patch 自动同步到各子模块。"""

    def __setattr__(self, name: str, value) -> None:
        super().__setattr__(name, value)
        if name.startswith('__') and name.endswith('__'):
            return
        for mod in _SUBMODULES:
            if name in mod.__dict__ and not isinstance(mod.__dict__.get(name), types.ModuleType):
                setattr(mod, name, value)

    def __delattr__(self, name: str) -> None:
        super().__delattr__(name)
        if name.startswith('__') and name.endswith('__'):
            return
        for mod in _SUBMODULES:
            if name in mod.__dict__ and not isinstance(mod.__dict__.get(name), types.ModuleType):
                delattr(mod, name)


sys.modules[__name__].__class__ = _SyncedFacadeModule
