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

ROOT = Path(__file__).resolve().parents[1]
_VENDOR_DIR = ROOT / 'vendor'
if _VENDOR_DIR.is_dir() and str(_VENDOR_DIR) not in sys.path:
    sys.path.insert(0, str(_VENDOR_DIR))

def _resolve_mysql_schema_path(root: Path = ROOT) -> Path:
    primary = root / 'deploy' / 'intranet' / 'runtime' / 'schema.unified.mysql.sql'
    if primary.is_file():
        return primary
    fallback = root / 'runtime' / 'schema.unified.mysql.sql'
    if fallback.is_file():
        return fallback
    return primary


MYSQL_SCHEMA_PATH = _resolve_mysql_schema_path()


class StorageConflictError(ValueError):
    """幂等冲突异常基类（映射 HTTP 409）。"""


class BatchIdConflictError(StorageConflictError):
    """同一 (source_id, batch_id) 提交了不同报文内容。"""


class MessageIdConflictError(StorageConflictError):
    """同一 message_id 提交了被篡改的不可变业务字段。"""


def apply_turn_review(turn: dict, flags: list[dict], status: str) -> None:
    """只更新复核标签，按 target_ref 精确作用于对应业务行，并在清空时同步移除旧行标签。"""
    clean_flags = [f for f in (flags or []) if isinstance(f, dict)]
    turn.update(risk_flags=clean_flags, review_flags=clean_flags, review_status=status)
    if isinstance(turn.get('parser'), dict):
        turn['parser'].update(risk_flags=clean_flags, review_status=status)

    def _flag_label(item: dict) -> str:
        code = str(item.get('code') or '').strip()
        if not code:
            return ''
        field = str(item.get('field') or '').strip()
        return f'{code}({field})' if field else code

    def _row_refs(row: dict) -> set[str]:
        refs: set[str] = set()
        for key in ('target_ref', 'deal_id', 'inquiry_id', 'quote_id', 'business_quote_id', 'record_id', 'row_id', 'id'):
            val = row.get(key)
            if isinstance(val, str) and val.strip():
                refs.add(val.strip())
        return refs

    global_codes: list[str] = []
    scoped_codes: dict[str, list[str]] = {}
    for item in clean_flags:
        lbl = _flag_label(item)
        if not lbl:
            continue
        tref = str(item.get('target_ref') or '').strip()
        if tref:
            bucket = scoped_codes.setdefault(tref, [])
            if lbl not in bucket:
                bucket.append(lbl)
        elif lbl not in global_codes:
            global_codes.append(lbl)

    rows = turn.get('business_rows')
    if isinstance(rows, list):
        has_any_row_match = any(
            isinstance(row, dict) and bool(_row_refs(row) & scoped_codes.keys())
            for row in rows
        )
        updated_rows = []
        for row in rows:
            if not isinstance(row, dict):
                updated_rows.append(row)
                continue
            r_codes = list(global_codes)
            if scoped_codes:
                refs = _row_refs(row)
                matched_refs = [ref for ref in scoped_codes if ref in refs]
                if matched_refs:
                    for ref in matched_refs:
                        for lbl in scoped_codes[ref]:
                            if lbl not in r_codes:
                                r_codes.append(lbl)
                elif not has_any_row_match:
                    for lbls in scoped_codes.values():
                        for lbl in lbls:
                            if lbl not in r_codes:
                                r_codes.append(lbl)
            updated_rows.append({
                **row,
                'risk_flags': r_codes,
                'risk_flags_text': ' / '.join(r_codes),
            })
        turn['business_rows'] = updated_rows


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


def epoch_ms_now() -> int:
    return int(time.time() * 1000)


def _json_dumps(value) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'), allow_nan=False)


def _json_loads(raw: str | None, default=None):
    if raw is None or raw == '':
        return default
    try:
        return json.loads(raw)
    except Exception:
        return default


def make_scope_key(domain: str, session_id: str) -> str:
    return hashlib.sha256(f'{domain}::{session_id}'.encode('utf-8')).hexdigest()


def make_message_key(domain: str, session_id: str, session_epoch: str, message_id: str) -> str:
    return hashlib.sha256(f'{domain}|{session_id}|{session_epoch}|{message_id}'.encode('utf-8')).hexdigest()


_IMMUTABLE_BASE = (
    'message_id', 'conversation_id', 'source_account_id', 'sender_id', 'message_direction',
    'message_time', 'raw_text', 'reply_to_message_id', 'reply_reference',
)
_IMMUTABLE_REFERENCES = (
    'reference_conversation_id', 'reference_source_account_id', 'reply_snapshot',
    'target_quote_id', 'target_ordinal', 'source_sequence', 'counterparty_id', 'deal_condition_rule',
    'target_record_id', 'collateral_record_id', 'list_revision',
)


def _immutable_digest(fields):
    canon = json.dumps(fields, sort_keys=True, ensure_ascii=False)
    return hashlib.sha256(canon.encode('utf-8')).hexdigest()


def legacy_message_digests(message):
    """只定位旧摘要格式。命中后仍须核实当时保存的引用和附件。"""
    base = {k: message.get(k) for k in _IMMUTABLE_BASE}
    extended = {k: message[k] for k in _IMMUTABLE_REFERENCES if message.get(k) is not None}
    return {_immutable_digest(base), _immutable_digest({**base, **extended})}


def _immutable_evidence(message, images=None):
    refs = {k: message[k] for k in (*_IMMUTABLE_REFERENCES, 'reference_counterparty_id', 'withdrawn_message_id')
            if message.get(k) is not None}
    originals = image_meta_from_payload(message.get('original_images')) if images is None else images
    content = message.get('content_type') or 'text'
    if originals and content == 'text':
        content = 'mixed' if str(message.get('raw_text') or '').strip() else 'image'
    available = bool(originals) and all(im.get('status') == 'available' for im in originals)
    attachments = [{k: item[k] for k in ('type', 'file_id', 'sha256', 'size', 'size_bytes', 'status')
                    if item.get(k) is not None} for item in message.get('attachments') or () if isinstance(item, dict)]
    return {**refs, 'content_type': content, 'source_text_complete': message.get('source_text_complete', True),
            'conversation_type': 'group' if message.get('conversation_type') == 'group' else 'single',
            'images_present': message.get('images_present', available),
            'original_images': originals, 'attachments': attachments}


def compute_immutable_message_sha256(message: dict, *, images=None) -> str:
    """v2 覆盖消息类型、完整性、原图和附件身份。只持久化摘要，不保存图片字节。"""
    fields = {k: message.get(k) for k in _IMMUTABLE_BASE}
    return _immutable_digest({'version': 2, **fields, **_immutable_evidence(message, images)})


SQLITE_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS hx_sessions (
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    scope_key TEXT NOT NULL UNIQUE,
    our_party TEXT NOT NULL,
    counterparty TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 0,
    total_turns INTEGER NOT NULL DEFAULT 0,
    state_json TEXT NULL,
    history_json TEXT NOT NULL,
    states_by_date_json TEXT NOT NULL,
    histories_by_date_json TEXT NOT NULL,
    lease_id TEXT NULL,
    lease_until_ms INTEGER NOT NULL DEFAULT 0,
    im_last_order_json TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (domain, session_id)
);
CREATE INDEX IF NOT EXISTS ix_hx_sessions_updated ON hx_sessions(updated_at);

CREATE TABLE IF NOT EXISTS hx_messages (
    message_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    conversation_id TEXT NOT NULL,
    conversation_type TEXT NOT NULL DEFAULT 'single',
    source_account_id TEXT NOT NULL,
    sender_id TEXT NOT NULL,
    message_direction TEXT NOT NULL,
    message_time TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL DEFAULT 0,
    source_sequence INTEGER NOT NULL DEFAULT 0,
    content_type TEXT NOT NULL DEFAULT 'text',
    raw_text TEXT NOT NULL,
    immutable_sha256 TEXT NOT NULL,
    source_text_complete INTEGER NOT NULL DEFAULT 1,
    processing_status TEXT NOT NULL DEFAULT 'ok',
    execution_engine TEXT NOT NULL DEFAULT '',
    elapsed_ms REAL NOT NULL DEFAULT 0,
    message_json TEXT NOT NULL,
    ui_view_json TEXT NOT NULL,
    engine_result_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    reply_to_message_id TEXT NOT NULL DEFAULT '',
    reply_snapshot_json TEXT NULL,
    parser_trace_json TEXT NULL,
    review_flags_json TEXT NULL,
    review_status TEXT NOT NULL DEFAULT 'none'
);
CREATE INDEX IF NOT EXISTS ix_hx_messages_session_turn ON hx_messages(domain, session_id, session_epoch, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_messages_status_time ON hx_messages(domain, processing_status, created_at);
CREATE INDEX IF NOT EXISTS ix_hx_messages_msgid ON hx_messages(message_id);
CREATE INDEX IF NOT EXISTS ix_hx_messages_review ON hx_messages(domain, review_status, created_at);

CREATE TABLE IF NOT EXISTS hx_inquiries (
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    inquiry_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    inquiry_status TEXT NOT NULL DEFAULT '',
    direction TEXT NOT NULL DEFAULT '',
    bond_code TEXT NOT NULL DEFAULT '',
    market TEXT NOT NULL DEFAULT '',
    bond_name TEXT NOT NULL DEFAULT '',
    tenor TEXT NOT NULL DEFAULT '',
    rate_or_yield REAL NULL,
    volume_or_amount_wan REAL NULL,
    our_account TEXT NOT NULL DEFAULT '',
    counterparty_account TEXT NOT NULL DEFAULT '',
    counterparty_institution TEXT NOT NULL DEFAULT '',
    is_deal INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 1,
    last_message_id TEXT NOT NULL DEFAULT '',
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (domain, session_id, inquiry_id, session_epoch)
);
CREATE INDEX IF NOT EXISTS ix_hx_inquiries_filter ON hx_inquiries(domain, inquiry_status, is_deal, updated_at);
CREATE INDEX IF NOT EXISTS ix_hx_inquiries_bond ON hx_inquiries(bond_code, updated_at);

CREATE TABLE IF NOT EXISTS hx_inquiry_revisions (
    revision_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    inquiry_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    version INTEGER NOT NULL DEFAULT 1,
    turn_no INTEGER NOT NULL DEFAULT 1,
    message_id TEXT NOT NULL,
    summary TEXT NOT NULL,
    operations_json TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_revisions_lookup ON hx_inquiry_revisions(domain, session_id, inquiry_id, turn_no);

CREATE TABLE IF NOT EXISTS hx_qidian_batches (
    source_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    ingest_mode TEXT NOT NULL DEFAULT 'sync',
    message_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'processed',
    last_error TEXT NULL,
    received_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (source_id, batch_id)
);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_batches_status ON hx_qidian_batches(status, received_at);

CREATE TABLE IF NOT EXISTS hx_qidian_messages (
    message_id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    immutable_sha256 TEXT NOT NULL,
    occurred_at_ms INTEGER NOT NULL DEFAULT 0,
    source_sequence INTEGER NOT NULL DEFAULT 0,
    dispatch_json TEXT NULL,
    status TEXT NOT NULL DEFAULT 'processed',
    attempts INTEGER NOT NULL DEFAULT 0,
    quota_attempts INTEGER NOT NULL DEFAULT 0,
    available_at_ms INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT NULL,
    last_error TEXT NULL,
    required_files_json TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_queue ON hx_qidian_messages(status, available_at_ms, occurred_at_ms, source_sequence);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_session ON hx_qidian_messages(domain, session_id, status, occurred_at_ms, source_sequence);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_batch ON hx_qidian_messages (source_id, batch_id, status);
CREATE INDEX IF NOT EXISTS ix_hx_qidian_msg_sid ON hx_qidian_messages (session_id, status, occurred_at_ms);

CREATE TABLE IF NOT EXISTS hx_collector_sources (
    source_id TEXT PRIMARY KEY,
    default_domain TEXT NULL,
    account_id TEXT NULL,
    client_running INTEGER NULL,
    logged_in INTEGER NULL,
    online INTEGER NULL,
    capture_status TEXT NULL,
    observed_at TEXT NULL,
    status_json TEXT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_downstream_outbox (
    delivery_id TEXT PRIMARY KEY,
    route TEXT NOT NULL,
    route_cn TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL DEFAULT 0,
    message_id TEXT NOT NULL,
    target_url TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    http_status INTEGER NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
    lease_id TEXT NULL,
    last_error TEXT NULL,
    ack_json TEXT NULL,
    elapsed_ms REAL NOT NULL DEFAULT 0,
    pushed_at TEXT NOT NULL,
    delivered_at TEXT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_due ON hx_downstream_outbox(status, next_retry_at_ms, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_session ON hx_downstream_outbox(domain, session_id, status, turn_no);
CREATE INDEX IF NOT EXISTS ix_hx_outbox_msg ON hx_downstream_outbox(domain, session_id, session_epoch, message_id);

CREATE TABLE IF NOT EXISTS hx_runtime_configs (
    config_key TEXT PRIMARY KEY,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_message_images (
    image_key TEXT PRIMARY KEY,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'body',
    image_index INTEGER NOT NULL DEFAULT 0,
    source_message_id TEXT NOT NULL DEFAULT '',
    sha256 TEXT NOT NULL DEFAULT '',
    size_bytes INTEGER NOT NULL DEFAULT 0,
    media_type TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT '',
    storage TEXT NOT NULL DEFAULT 'none',
    image_bytes BLOB NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_message_images_msg ON hx_message_images(domain, session_id, message_id);
CREATE INDEX IF NOT EXISTS ix_hx_message_images_sha ON hx_message_images(sha256);

CREATE TABLE IF NOT EXISTS hx_files (
    file_id TEXT PRIMARY KEY,
    sha256 TEXT NOT NULL,
    size_bytes INTEGER NOT NULL DEFAULT 0,
    mime TEXT NOT NULL DEFAULT '',
    file_type TEXT NOT NULL DEFAULT 'file',
    file_name TEXT NOT NULL DEFAULT '',
    storage_path TEXT NOT NULL DEFAULT '',
    self_id TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS hx_review_flags (
    flag_key TEXT PRIMARY KEY,
    message_key TEXT NOT NULL,
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    message_id TEXT NOT NULL,
    source TEXT NOT NULL,
    code TEXT NOT NULL,
    field TEXT NOT NULL DEFAULT '',
    target_ref TEXT NOT NULL DEFAULT '',
    rule_value_json TEXT NULL,
    suspected_value_json TEXT NULL,
    reason TEXT NOT NULL DEFAULT '',
    review_run_id TEXT NOT NULL DEFAULT '',
    rule_version TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    handled_by TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_status ON hx_review_flags(domain, status, created_at);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_msg ON hx_review_flags(message_key);
CREATE INDEX IF NOT EXISTS ix_hx_review_flags_code ON hx_review_flags(code, created_at);

CREATE TABLE IF NOT EXISTS hx_mq_outbox (
    mq_message_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL DEFAULT '',
    topic TEXT NOT NULL,
    route TEXT NOT NULL DEFAULT '',
    parser_service TEXT NOT NULL DEFAULT '',
    domain TEXT NOT NULL,
    session_id TEXT NOT NULL,
    session_epoch TEXT NOT NULL DEFAULT '',
    turn_no INTEGER NOT NULL DEFAULT 0,
    message_id TEXT NOT NULL,
    partition_key TEXT NOT NULL DEFAULT '',
    send_time_ms INTEGER NOT NULL DEFAULT 0,
    kafka_partition INTEGER NULL,
    kafka_offset INTEGER NULL,
    fast_path INTEGER NOT NULL DEFAULT 1,
    has_deal INTEGER NOT NULL DEFAULT 0,
    has_risk_conflict INTEGER NOT NULL DEFAULT 0,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'staged',
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 8,
    next_retry_at_ms INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NULL,
    created_at TEXT NOT NULL,
    published_at TEXT NULL,
    updated_at TEXT NOT NULL,
    lease_until_ms INTEGER NOT NULL DEFAULT 0,
    claim_token TEXT NULL
);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_due ON hx_mq_outbox(status, next_retry_at_ms, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_topic ON hx_mq_outbox(topic, status, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_session ON hx_mq_outbox(domain, session_id, send_time_ms);
CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_sendtime ON hx_mq_outbox(send_time_ms, turn_no);
"""

# 存量库自动补列（CREATE TABLE IF NOT EXISTS 不会给已有表加列）。两种方言语法兼容的最小 DDL。
SCHEMA_COLUMN_MIGRATIONS: tuple[tuple[str, str, str, str], ...] = (
    # (table, column, sqlite_ddl, mysql_ddl)
    (
        'hx_messages',
        'reply_to_message_id',
        "ALTER TABLE hx_messages ADD COLUMN reply_to_message_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_messages ADD COLUMN reply_to_message_id VARCHAR(191) NOT NULL DEFAULT ''",
    ),
    (
        'hx_messages',
        'reply_snapshot_json',
        'ALTER TABLE hx_messages ADD COLUMN reply_snapshot_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN reply_snapshot_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'parser_trace_json',
        'ALTER TABLE hx_messages ADD COLUMN parser_trace_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN parser_trace_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'review_flags_json',
        'ALTER TABLE hx_messages ADD COLUMN review_flags_json TEXT NULL',
        'ALTER TABLE hx_messages ADD COLUMN review_flags_json LONGTEXT NULL',
    ),
    (
        'hx_messages',
        'review_status',
        "ALTER TABLE hx_messages ADD COLUMN review_status TEXT NOT NULL DEFAULT 'none'",
        "ALTER TABLE hx_messages ADD COLUMN review_status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'none'",
    ),
    (
        'hx_qidian_messages',
        'required_files_json',
        'ALTER TABLE hx_qidian_messages ADD COLUMN required_files_json TEXT NULL',
        'ALTER TABLE hx_qidian_messages ADD COLUMN required_files_json TEXT NULL',
    ),
    (
        'hx_qidian_messages',
        'quota_attempts',
        'ALTER TABLE hx_qidian_messages ADD COLUMN quota_attempts INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_qidian_messages ADD COLUMN quota_attempts INT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'mq_message_id',
        "ALTER TABLE hx_mq_outbox ADD COLUMN mq_message_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN mq_message_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'event_id',
        "ALTER TABLE hx_mq_outbox ADD COLUMN event_id TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN event_id VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'route',
        "ALTER TABLE hx_mq_outbox ADD COLUMN route TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN route VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'parser_service',
        "ALTER TABLE hx_mq_outbox ADD COLUMN parser_service TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN parser_service VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'send_time_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN send_time_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN send_time_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'kafka_partition',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_partition INTEGER NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_partition INT NULL',
    ),
    (
        'hx_mq_outbox',
        'kafka_offset',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_offset INTEGER NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN kafka_offset BIGINT NULL',
    ),
    (
        'hx_mq_outbox',
        'fast_path',
        'ALTER TABLE hx_mq_outbox ADD COLUMN fast_path INTEGER NOT NULL DEFAULT 1',
        'ALTER TABLE hx_mq_outbox ADD COLUMN fast_path TINYINT UNSIGNED NOT NULL DEFAULT 1',
    ),
    (
        'hx_mq_outbox',
        'has_deal',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_deal INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_deal TINYINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'has_risk_conflict',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_risk_conflict INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN has_risk_conflict TINYINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'payload_sha256',
        "ALTER TABLE hx_mq_outbox ADD COLUMN payload_sha256 TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_mq_outbox ADD COLUMN payload_sha256 CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_mq_outbox',
        'max_attempts',
        'ALTER TABLE hx_mq_outbox ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 8',
        'ALTER TABLE hx_mq_outbox ADD COLUMN max_attempts INT UNSIGNED NOT NULL DEFAULT 8',
    ),
    (
        'hx_mq_outbox',
        'next_retry_at_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN next_retry_at_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN next_retry_at_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'published_at',
        'ALTER TABLE hx_mq_outbox ADD COLUMN published_at TEXT NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN published_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    # MQ outbox 原子领取（CAS + 租约）：status='sending'/'pending' 行在 lease_until_ms 之前只归 claim_token 持有者发送
    (
        'hx_mq_outbox',
        'lease_until_ms',
        'ALTER TABLE hx_mq_outbox ADD COLUMN lease_until_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_mq_outbox ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_mq_outbox',
        'claim_token',
        'ALTER TABLE hx_mq_outbox ADD COLUMN claim_token TEXT NULL',
        'ALTER TABLE hx_mq_outbox ADD COLUMN claim_token VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    (
        'hx_sessions',
        'scope_key',
        "ALTER TABLE hx_sessions ADD COLUMN scope_key TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN scope_key CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'our_party',
        "ALTER TABLE hx_sessions ADD COLUMN our_party TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN our_party VARCHAR(255) NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'counterparty',
        "ALTER TABLE hx_sessions ADD COLUMN counterparty TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN counterparty VARCHAR(255) NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'session_epoch',
        "ALTER TABLE hx_sessions ADD COLUMN session_epoch TEXT NOT NULL DEFAULT ''",
        "ALTER TABLE hx_sessions ADD COLUMN session_epoch VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT ''",
    ),
    (
        'hx_sessions',
        'version',
        'ALTER TABLE hx_sessions ADD COLUMN version INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN version BIGINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'total_turns',
        'ALTER TABLE hx_sessions ADD COLUMN total_turns INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN total_turns BIGINT UNSIGNED NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'state_json',
        'ALTER TABLE hx_sessions ADD COLUMN state_json TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN state_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'history_json',
        "ALTER TABLE hx_sessions ADD COLUMN history_json TEXT NOT NULL DEFAULT '[]'",
        'ALTER TABLE hx_sessions ADD COLUMN history_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'states_by_date_json',
        "ALTER TABLE hx_sessions ADD COLUMN states_by_date_json TEXT NOT NULL DEFAULT '{}'",
        'ALTER TABLE hx_sessions ADD COLUMN states_by_date_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'histories_by_date_json',
        "ALTER TABLE hx_sessions ADD COLUMN histories_by_date_json TEXT NOT NULL DEFAULT '{}'",
        'ALTER TABLE hx_sessions ADD COLUMN histories_by_date_json LONGTEXT NULL',
    ),
    (
        'hx_sessions',
        'lease_id',
        'ALTER TABLE hx_sessions ADD COLUMN lease_id TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN lease_id VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NULL',
    ),
    (
        'hx_sessions',
        'lease_until_ms',
        'ALTER TABLE hx_sessions ADD COLUMN lease_until_ms INTEGER NOT NULL DEFAULT 0',
        'ALTER TABLE hx_sessions ADD COLUMN lease_until_ms BIGINT NOT NULL DEFAULT 0',
    ),
    (
        'hx_sessions',
        'im_last_order_json',
        'ALTER TABLE hx_sessions ADD COLUMN im_last_order_json TEXT NULL',
        'ALTER TABLE hx_sessions ADD COLUMN im_last_order_json TEXT NULL',
    ),
)

# 增量迁移和只读预检共用有序列清单。MySQL 5.6/5.7 不支持 CREATE INDEX IF NOT EXISTS。
REQUIRED_QUEUE_INDEXES = {
    'ix_hx_qidian_msg_batch': ('source_id', 'batch_id', 'status'),
    'ix_hx_qidian_msg_sid': ('session_id', 'status', 'occurred_at_ms'),
}
LEGACY_SCOPE_COLUMN_DDL = 'ALTER TABLE hx_sessions ADD COLUMN legacy_scope_key TEXT NULL'
UNIQUE_SCOPE_INDEX_DDL = 'CREATE UNIQUE INDEX uk_hx_sessions_scope ON hx_sessions (scope_key)'
LEGACY_QUOTA_MARKER = 'migration.qidian_quota_attempts.v1'
LEGACY_QUOTA_PENDING = (
    "status='queued' AND lease_id IS NULL AND attempts>0 "
    "AND INSTR(last_error, 'DIFY_QUOTA_EXHAUSTED:')=1"
)
SCHEMA_INDEX_MIGRATIONS: tuple[tuple[str, str, str, str], ...] = tuple(
    (
        'hx_qidian_messages', name,
        f"CREATE INDEX IF NOT EXISTS {name} ON hx_qidian_messages ({', '.join(columns)})",
        f"CREATE INDEX {name} ON hx_qidian_messages ({', '.join(columns)})",
    )
    for name, columns in REQUIRED_QUEUE_INDEXES.items()
) + (
    (
        'hx_messages', 'ix_hx_messages_msgid',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_msgid ON hx_messages(message_id)',
        'CREATE INDEX ix_hx_messages_msgid ON hx_messages (message_id)',
    ),
    (
        'hx_messages', 'ix_hx_messages_review',
        'CREATE INDEX IF NOT EXISTS ix_hx_messages_review ON hx_messages(domain, review_status, created_at)',
        'CREATE INDEX ix_hx_messages_review ON hx_messages (domain, review_status, created_at)',
    ),
    (
        'hx_inquiries', 'ix_hx_inquiries_bond',
        'CREATE INDEX IF NOT EXISTS ix_hx_inquiries_bond ON hx_inquiries(bond_code, updated_at)',
        'CREATE INDEX ix_hx_inquiries_bond ON hx_inquiries (bond_code, updated_at)',
    ),
    (
        'hx_downstream_outbox', 'ix_hx_outbox_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_outbox_msg ON hx_downstream_outbox(domain, session_id, session_epoch, message_id)',
        'CREATE INDEX ix_hx_outbox_msg ON hx_downstream_outbox (domain, session_id, session_epoch, message_id)',
    ),
    (
        'hx_message_images', 'ix_hx_message_images_msg',
        'CREATE INDEX IF NOT EXISTS ix_hx_message_images_msg ON hx_message_images(domain, session_id, message_id)',
        'CREATE INDEX ix_hx_message_images_msg ON hx_message_images (domain, session_id, message_id)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_due',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_due ON hx_mq_outbox(status, next_retry_at_ms, send_time_ms)',
        'CREATE INDEX ix_hx_mq_outbox_due ON hx_mq_outbox (status, next_retry_at_ms, send_time_ms)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_topic',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_topic ON hx_mq_outbox(topic, status, send_time_ms)',
        'CREATE INDEX ix_hx_mq_outbox_topic ON hx_mq_outbox (topic, status, send_time_ms)',
    ),
    (
        'hx_mq_outbox', 'ix_hx_mq_outbox_sendtime',
        'CREATE INDEX IF NOT EXISTS ix_hx_mq_outbox_sendtime ON hx_mq_outbox(send_time_ms, turn_no)',
        'CREATE INDEX ix_hx_mq_outbox_sendtime ON hx_mq_outbox (send_time_ms, turn_no)',
    ),
)


def make_image_key(domain: str, session_id: str, message_id: str, role: str, image_index: int) -> str:
    return hashlib.sha256(f'{domain}|{session_id}|{message_id}|{role}|{int(image_index)}'.encode('utf-8')).hexdigest()


def image_meta_from_payload(images) -> list[dict]:
    """从请求 original_images 提取可落库的图片元数据（不含字节）。"""
    out: list[dict] = []
    if not isinstance(images, list):
        return out
    for idx, im in enumerate(images):
        if not isinstance(im, dict):
            continue
        size = im.get('size_bytes')
        digest = str(im.get('sha256') or '')
        if not digest or size is None:
            raw = im.get('bytes')
            if not raw and im.get('data_base64'):
                try:
                    raw = base64.b64decode(im['data_base64'], validate=True)
                except (TypeError, ValueError):
                    raw = None
            if isinstance(raw, bytes):
                digest = digest or hashlib.sha256(raw).hexdigest()
                size = len(raw) if size is None else size
        out.append({
            'image_index': idx,
            'sha256': digest[:64],
            'size_bytes': size if isinstance(size, int) and not isinstance(size, bool) else 0,
            'media_type': str(im.get('media_type') or '')[:64],
            'status': str(im.get('status') or '')[:32],
        })
    return out


ALL_UNIFIED_TABLES: tuple[str, ...] = (
    'hx_sessions',
    'hx_messages',
    'hx_inquiries',
    'hx_inquiry_revisions',
    'hx_qidian_batches',
    'hx_qidian_messages',
    'hx_collector_sources',
    'hx_downstream_outbox',
    'hx_runtime_configs',
    'hx_message_images',
    'hx_files',
    'hx_review_flags',
    'hx_mq_outbox',
)

# 统一库各表必选列清单（含全部 SCHEMA_COLUMN_MIGRATIONS 迁移列），供 check_schema() 在 SQLite/MySQL 上零权限依赖校验。
REQUIRED_TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    'hx_sessions': (
        'domain', 'session_id', 'scope_key', 'our_party', 'counterparty',
        'session_epoch', 'version', 'total_turns', 'state_json', 'history_json',
        'states_by_date_json', 'histories_by_date_json', 'lease_id',
        'lease_until_ms', 'im_last_order_json', 'created_at', 'updated_at',
    ),
    'hx_messages': (
        'message_key', 'domain', 'session_id', 'session_epoch', 'turn_no',
        'message_id', 'conversation_id', 'conversation_type', 'source_account_id',
        'sender_id', 'message_direction', 'message_time', 'occurred_at_ms',
        'source_sequence', 'content_type', 'raw_text', 'immutable_sha256',
        'source_text_complete', 'processing_status', 'execution_engine',
        'elapsed_ms', 'message_json', 'ui_view_json', 'engine_result_json',
        'created_at', 'reply_to_message_id', 'reply_snapshot_json',
        'parser_trace_json', 'review_flags_json', 'review_status',
    ),
    'hx_inquiries': (
        'domain', 'session_id', 'inquiry_id', 'session_epoch', 'inquiry_status',
        'direction', 'bond_code', 'market', 'bond_name', 'tenor',
        'rate_or_yield', 'volume_or_amount_wan', 'our_account',
        'counterparty_account', 'counterparty_institution', 'is_deal',
        'version', 'last_message_id', 'payload_json', 'created_at', 'updated_at',
    ),
    'hx_inquiry_revisions': (
        'revision_key', 'domain', 'session_id', 'inquiry_id', 'session_epoch',
        'version', 'turn_no', 'message_id', 'summary', 'operations_json',
        'created_at',
    ),
    'hx_qidian_batches': (
        'source_id', 'batch_id', 'payload_sha256', 'ingest_mode',
        'message_count', 'status', 'last_error', 'received_at', 'updated_at',
    ),
    'hx_qidian_messages': (
        'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
        'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
        'status', 'attempts', 'quota_attempts', 'available_at_ms', 'lease_id', 'last_error',
        'required_files_json', 'created_at', 'updated_at',
    ),
    'hx_collector_sources': (
        'source_id', 'default_domain', 'account_id', 'client_running',
        'logged_in', 'online', 'capture_status', 'observed_at', 'status_json',
        'updated_at',
    ),
    'hx_downstream_outbox': (
        'delivery_id', 'route', 'route_cn', 'domain', 'session_id',
        'session_epoch', 'turn_no', 'message_id', 'target_url', 'payload_json',
        'status', 'http_status', 'attempts', 'max_attempts', 'next_retry_at_ms',
        'lease_id', 'last_error', 'ack_json', 'elapsed_ms', 'pushed_at',
        'delivered_at', 'created_at', 'updated_at',
    ),
    'hx_runtime_configs': ('config_key', 'config_json', 'updated_at'),
    'hx_message_images': (
        'image_key', 'domain', 'session_id', 'session_epoch', 'message_id',
        'role', 'image_index', 'source_message_id', 'sha256', 'size_bytes',
        'media_type', 'status', 'storage', 'image_bytes', 'created_at',
        'updated_at',
    ),
    'hx_files': (
        'file_id', 'sha256', 'size_bytes', 'mime', 'file_type', 'file_name',
        'storage_path', 'self_id', 'message_id', 'created_at', 'updated_at',
    ),
    'hx_review_flags': (
        'flag_key', 'message_key', 'domain', 'session_id', 'session_epoch',
        'message_id', 'source', 'code', 'field', 'target_ref', 'rule_value_json',
        'suspected_value_json', 'reason', 'review_run_id', 'rule_version',
        'status', 'handled_by', 'created_at', 'updated_at',
    ),
    'hx_mq_outbox': (
        'mq_message_id', 'event_id', 'topic', 'route', 'parser_service',
        'domain', 'session_id', 'session_epoch', 'turn_no', 'message_id',
        'partition_key', 'send_time_ms', 'kafka_partition', 'kafka_offset',
        'fast_path', 'has_deal', 'has_risk_conflict', 'payload_json',
        'payload_sha256', 'status', 'attempts', 'max_attempts',
        'next_retry_at_ms', 'last_error', 'created_at', 'published_at',
        'updated_at', 'lease_until_ms', 'claim_token',
    ),
}


class _SQLiteCursorAdapter:
    def __init__(self, cur: sqlite3.Cursor) -> None:
        self._cur = cur

    def execute(self, sql_qmark: str, params: tuple | list = ()) -> None:
        self._cur.execute(sql_qmark, tuple(params))

    def fetchone(self) -> dict | None:
        row = self._cur.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self) -> list[dict]:
        return [dict(r) for r in self._cur.fetchall()]

    @property
    def rowcount(self) -> int:
        return self._cur.rowcount


class _TracedSQLiteConnection(sqlite3.Connection):
    """跟踪是否挂载了 SQLite trace 回调；诊断/测试对写连接挂载 trace 时自动回退到该连接执行读查询。"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._has_trace_callback = False

    def set_trace_callback(self, trace_callback):
        self._has_trace_callback = trace_callback is not None
        return super().set_trace_callback(trace_callback)


class _SQLiteDriver:
    dialect = 'sqlite'

    def __init__(self, db_path: str | Path, *, read_pool_size: int = 16) -> None:
        raw_p = str(db_path).strip()
        self.is_memory = raw_p == ':memory:' or raw_p.startswith('file::memory:')
        if not self.is_memory:
            p = Path(raw_p)
            p.parent.mkdir(parents=True, exist_ok=True)
            self.target = str(p.resolve())
            self._reader_uri: str | None = Path(self.target).as_uri() + '?mode=ro'
        else:
            self.target = ':memory:'
            self._reader_uri = None
        self._lock = threading.RLock()
        self._in_tx = False
        self._local = threading.local()
        self._closed = False
        self._readers_lock = threading.Lock()
        self._reader_pool: queue.LifoQueue = queue.LifoQueue(maxsize=max(2, int(read_pool_size)))
        self._reader_conns: set[sqlite3.Connection] = set()
        self._conn = sqlite3.connect(
            self.target,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,
            factory=_TracedSQLiteConnection,
        )
        self._conn.row_factory = sqlite3.Row
        if not self.is_memory:
            self._conn.execute('PRAGMA journal_mode=WAL')
            self._conn.execute('PRAGMA synchronous=NORMAL')
        self._conn.execute('PRAGMA foreign_keys=ON')
        self._conn.execute('PRAGMA busy_timeout=30000')

    def _open_reader_conn(self) -> sqlite3.Connection:
        assert self._reader_uri is not None
        conn = sqlite3.connect(
            self._reader_uri,
            uri=True,
            timeout=30.0,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute('PRAGMA query_only=ON')
        conn.execute('PRAGMA busy_timeout=30000')
        return conn

    def _discard_reader(self, conn: sqlite3.Connection) -> None:
        with self._readers_lock:
            self._reader_conns.discard(conn)
        try:
            conn.close()
        except Exception:
            pass

    def _checkout_reader(self) -> sqlite3.Connection:
        with self._readers_lock:
            if self._closed:
                raise sqlite3.ProgrammingError('Cannot operate on a closed database.')
            try:
                return self._reader_pool.get_nowait()
            except queue.Empty:
                pass
        conn = self._open_reader_conn()
        with self._readers_lock:
            if not self._closed:
                self._reader_conns.add(conn)
                return conn
        conn.close()
        raise sqlite3.ProgrammingError('Cannot operate on a closed database.')

    def _checkin_reader(self, conn: sqlite3.Connection) -> None:
        with self._readers_lock:
            if not self._closed:
                try:
                    self._reader_pool.put_nowait(conn)
                    return
                except queue.Full:
                    pass
        self._discard_reader(conn)

    def init_schema(self) -> None:
        with self._lock:
            # 先对存量已存在老表执行补列，再执行 SQLITE_SCHEMA_DDL（避免在缺失增量列的老表上创建新索引时报错）
            for table, column, sqlite_ddl, _mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                cols = {str(r['name']) for r in self._conn.execute(f'PRAGMA table_info({table})').fetchall()}
                if cols and column not in cols:
                    self._conn.execute(sqlite_ddl)
            self._conn.executescript(SQLITE_SCHEMA_DDL)
            for table, column, sqlite_ddl, _mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                cols = {str(r['name']) for r in self._conn.execute(f'PRAGMA table_info({table})').fetchall()}
                if column not in cols:
                    self._conn.execute(sqlite_ddl)
            for _table, _idx, sqlite_ddl, _mysql_ddl in SCHEMA_INDEX_MIGRATIONS:
                self._conn.execute(sqlite_ddl)

    @contextmanager
    def transaction(self, *, write: bool = True):
        # 文件型 SQLite WAL 模式下，只读事务走独立并发只读连接池，不阻塞于全局写锁；
        # 若当前线程已处于外层写事务中，仍复用写连接以保持读己所写语义。
        if (
            not write
            and not self.is_memory
            and getattr(self._local, 'write_depth', 0) == 0
            and not getattr(self._conn, '_has_trace_callback', False)
        ):
            active_ro = getattr(self._local, 'reader_conn', None)
            outer = active_ro is None
            conn = self._checkout_reader() if outer else active_ro
            broken = False
            if outer:
                self._local.reader_conn = conn
            try:
                if outer:
                    try:
                        conn.execute('BEGIN')
                    except BaseException:
                        broken = True
                        raise
                cur = conn.cursor()
                try:
                    yield _SQLiteCursorAdapter(cur)
                    if outer:
                        conn.execute('COMMIT')
                except BaseException:
                    if outer:
                        try:
                            conn.execute('ROLLBACK')
                        except Exception:
                            broken = True
                    raise
                finally:
                    cur.close()
            finally:
                if outer:
                    self._local.reader_conn = None
                    if broken:
                        self._discard_reader(conn)
                    else:
                        self._checkin_reader(conn)
            return

        with self._lock:
            outer = not self._in_tx
            if outer:
                self._conn.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
                self._in_tx = True
            if write:
                self._local.write_depth = getattr(self._local, 'write_depth', 0) + 1
            cur = self._conn.cursor()
            try:
                yield _SQLiteCursorAdapter(cur)
                if outer:
                    self._conn.execute('COMMIT')
            except BaseException:
                if outer:
                    try:
                        self._conn.execute('ROLLBACK')
                    except Exception:
                        pass
                raise
            finally:
                cur.close()
                if write:
                    self._local.write_depth = max(0, getattr(self._local, 'write_depth', 1) - 1)
                if outer:
                    self._in_tx = False

    def upsert_sql(
        self,
        table: str,
        cols: list[str],
        pk_cols: list[str],
        update_cols: list[str],
        coalesce_cols: tuple[str, ...] = (),
    ) -> str:
        col_list = ', '.join(cols)
        phs = ', '.join(['?'] * len(cols))
        pk_list = ', '.join(pk_cols)
        if not update_cols and not coalesce_cols:
            return f'INSERT OR IGNORE INTO {table} ({col_list}) VALUES ({phs})'
        updates = ', '.join(
            [f'{c}=excluded.{c}' for c in update_cols]
            + [f"{c}=COALESCE(NULLIF(excluded.{c}, ''), {c})" for c in coalesce_cols]
        )
        return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON CONFLICT({pk_list}) DO UPDATE SET {updates}'

    def for_update_suffix(self) -> str:
        return ''

    def for_update_skip_locked_suffix(self) -> str:
        return ''

    def display_target(self) -> str:
        return f'sqlite:///{self.target}'

    def close(self) -> None:
        # 只从空闲池摘取连接。使用中的连接归借用它的线程，归还时再关闭。
        idle = []
        with self._readers_lock:
            self._closed = True
            while True:
                try:
                    idle.append(self._reader_pool.get_nowait())
                except queue.Empty:
                    break
        for conn in idle:
            self._discard_reader(conn)
        with self._lock:
            try:
                self._conn.close()
            except Exception:
                pass


class _MySQLCursorAdapter:
    def __init__(self, cur) -> None:
        self._cur = cur

    def execute(self, sql_qmark: str, params: tuple | list = ()) -> None:
        if params:
            sql_pct = sql_qmark.replace('%', '%%').replace('?', '%s')
            self._cur.execute(sql_pct, tuple(params))
        else:
            self._cur.execute(sql_qmark)

    def fetchone(self) -> dict | None:
        row = self._cur.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self) -> list[dict]:
        return [dict(r) for r in (self._cur.fetchall() or ())]

    @property
    def rowcount(self) -> int:
        return int(getattr(self._cur, 'rowcount', 0) or 0)


def parse_mysql_options_from_env(environ: dict[str, str] | None = None) -> dict:
    env = environ if environ is not None else os.environ

    def _req(name: str) -> str:
        val = (env.get(name) or '').strip()
        if not val:
            raise ValueError(f'{name}_REQUIRED')
        return val

    try:
        port = int(env.get('MYSQL_PORT') or '3306')
        if not (1 <= port <= 65535):
            raise ValueError
    except ValueError:
        raise ValueError('MYSQL_PORT_INVALID') from None

    opts: dict = {
        'host': _req('MYSQL_HOST'),
        'port': port,
        'user': _req('MYSQL_USER'),
        'password': _req('MYSQL_PASSWORD'),
        'database': _req('MYSQL_DATABASE'),
        'charset': 'utf8mb4',
        'autocommit': True,
        'connect_timeout': int(env.get('MYSQL_CONNECT_TIMEOUT') or '10'),
        'read_timeout': int(env.get('MYSQL_READ_TIMEOUT') or '45'),
        'write_timeout': int(env.get('MYSQL_WRITE_TIMEOUT') or '45'),
        'init_command': 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED',
    }
    ca = (env.get('MYSQL_SSL_CA') or '').strip() or None
    cert = (env.get('MYSQL_SSL_CERT') or '').strip() or None
    key = (env.get('MYSQL_SSL_KEY') or '').strip() or None
    if bool(cert) != bool(key) or (cert and not ca):
        raise ValueError('MYSQL_TLS_CONFIGURATION_INVALID')
    for p_str in (ca, cert, key):
        if p_str and not Path(p_str).is_file():
            raise ValueError('MYSQL_TLS_FILE_UNAVAILABLE')
    if ca:
        opts.update(ssl_ca=ca, ssl_verify_cert=True, ssl_verify_identity=True)
        if cert:
            opts.update(ssl_cert=cert, ssl_key=key)
    return opts


def parse_mysql_server_version(version_str: str | None) -> tuple[tuple[int, int, int], str]:
    """解析 MySQL 兼容数据库服务端版本字符串，返回 `((major, minor, patch), vendor)`。
    识别旧版 MySQL 5.5/5.6/5.7、新版 MySQL 8.0/8.4+，以及 MariaDB / OceanBase / TiDB 等银行常用兼容引擎。
    """
    raw = str(version_str or '').strip()
    low = raw.lower()
    if 'mariadb' in low:
        vendor = 'mariadb'
    elif 'oceanbase' in low:
        vendor = 'oceanbase'
    elif 'tidb' in low:
        vendor = 'tidb'
    else:
        vendor = 'mysql'
    import re as _re
    m = _re.match(r'^(\d+)\.(\d+)(?:\.(\d+))?', raw)
    if not m:
        return (0, 0, 0), vendor
    return (int(m.group(1)), int(m.group(2)), int(m.group(3) or 0)), vendor


def supports_mysql_odku_row_alias(version_str: str | None) -> bool:
    """保守判断服务端是否原生支持 `INSERT ... VALUES (...) AS _new ON DUPLICATE KEY UPDATE` (MySQL 8.0.19+)。
    对于低版本 MySQL 5.5/5.6/5.7/8.0.0~8.0.18、MariaDB、OceanBase、TiDB 或未知版本，一律保守返回 `False`（采用全版本通用 `VALUES(col)`）。
    """
    ver_tuple, vendor = parse_mysql_server_version(version_str)
    return vendor == 'mysql' and ver_tuple >= (8, 0, 19)


class _MySQLDriver:
    dialect = 'mysql'

    def __init__(
        self,
        mysql_options: dict | None = None,
        *,
        connection_factory=None,
        pool_size: int = 12,
        max_connections: int | None = None,
        legacy_odku_values: bool | None = None,
        compat_mode: str | None = None,
        ping_idle_seconds: float | None = None,
    ) -> None:
        self._opts = dict(mysql_options or {})
        eff_mode = (
            compat_mode
            if compat_mode is not None
            else (os.environ.get('MYSQL_COMPAT_MODE') or 'auto')
        ).strip().lower()
        self.compat_mode = eff_mode
        if ping_idle_seconds is not None:
            self._ping_idle_seconds = max(0.0, float(ping_idle_seconds))
        else:
            raw_idle = (os.environ.get('MYSQL_PING_IDLE_SECONDS') or '30.0').strip()
            try:
                self._ping_idle_seconds = max(0.0, float(raw_idle))
            except ValueError:
                self._ping_idle_seconds = 30.0
        if legacy_odku_values is not None:
            self._force_legacy_odku: bool | None = bool(legacy_odku_values)
        elif eff_mode in ('legacy', 'conservative', '5.5', '5.6', '5.7', 'mariadb', 'oceanbase', 'tidb'):
            self._force_legacy_odku = True
        elif (os.environ.get('MYSQL_LEGACY_ODKU_VALUES') or '').strip().lower() in ('1', 'true', 'yes'):
            self._force_legacy_odku = True
        else:
            self._force_legacy_odku = None
        # 保守默认使用旧版本通用的 VALUES(col)，仅当探测确认为原生 MySQL >= 8.0.19 且未强制 legacy 时才启用 AS _new 行别名
        self._use_row_alias = False
        self.server_version: str = ''
        self.server_vendor: str = 'unknown'
        self._version_probed = False
        eff_pool = max(2, int(pool_size))
        if max_connections is not None:
            eff_max_conns = max(eff_pool, int(max_connections))
        else:
            raw_mc = (os.environ.get('MYSQL_MAX_CONNECTIONS') or '').strip()
            try:
                eff_max_conns = max(eff_pool, int(raw_mc)) if raw_mc else max(eff_pool * 2, 24)
            except ValueError:
                eff_max_conns = max(eff_pool * 2, 24)
        self._max_connections = eff_max_conns
        self._conn_sem = threading.BoundedSemaphore(eff_max_conns)
        self._pool: queue.LifoQueue = queue.LifoQueue(maxsize=eff_pool)
        self._all_conns: list = []
        self._conn_last_used: dict[int, float] = {}
        self._lock = threading.Lock()
        self._closed = False
        if connection_factory is not None:
            self._factory = connection_factory
        else:
            pymysql = importlib.import_module('pymysql')
            pymysql_cursors = importlib.import_module('pymysql.cursors')

            conn_opts = dict(self._opts)
            conn_opts['cursorclass'] = pymysql_cursors.DictCursor
            if isinstance(conn_opts.get('password'), str):
                conn_opts['password'] = conn_opts['password'].encode('utf-8')
            self._factory = lambda: pymysql.connect(**conn_opts)

    def _probe_version_once(self, conn) -> None:
        if self._version_probed:
            return
        with self._lock:
            if self._version_probed:
                return
            self._version_probed = True
            ver_str = ''
            cur = None
            try:
                cur = conn.cursor()
                cur.execute('SELECT VERSION() AS ver')
                row = cur.fetchone()
                if isinstance(row, dict):
                    ver_str = str(row.get('ver') or next(iter(row.values()), '') or '')
                elif isinstance(row, (tuple, list)) and row:
                    ver_str = str(row[0] or '')
            except Exception:
                ver_str = ''
            finally:
                if cur is not None:
                    try:
                        cur.close()
                    except Exception:
                        pass
            self.server_version = ver_str
            _, self.server_vendor = parse_mysql_server_version(ver_str)
            if self._force_legacy_odku is True:
                self._use_row_alias = False
            elif self._force_legacy_odku is False:
                self._use_row_alias = True if not ver_str else supports_mysql_odku_row_alias(ver_str)
            else:
                self._use_row_alias = supports_mysql_odku_row_alias(ver_str)

    def _discard_conn(self, conn, *, release_permit: bool = False) -> None:
        with self._lock:
            self._conn_last_used.pop(id(conn), None)
            try:
                self._all_conns.remove(conn)
            except ValueError:
                pass
        try:
            conn.close()
        except Exception:
            pass
        if release_permit:
            try:
                self._conn_sem.release()
            except ValueError:
                pass

    def _checkout(self):
        if not self._conn_sem.acquire(timeout=30.0):
            raise TimeoutError('MYSQL_POOL_EXHAUSTED')
        try:
            while True:
                with self._lock:
                    if self._closed:
                        raise RuntimeError('MYSQL_POOL_CLOSED')
                    try:
                        conn = self._pool.get_nowait()
                    except queue.Empty:
                        conn = None
                if conn is None:
                    conn = self._factory()
                    with self._lock:
                        closed = self._closed
                        if not closed:
                            self._all_conns.append(conn)
                            self._conn_last_used[id(conn)] = time.monotonic()
                    if closed:
                        conn.close()
                        raise RuntimeError('MYSQL_POOL_CLOSED')
                    try:
                        self._probe_version_once(conn)
                    except BaseException:
                        self._discard_conn(conn, release_permit=False)
                        raise
                    return conn
                if getattr(conn, 'open', True) is False or bool(getattr(conn, 'closed', False)):
                    self._discard_conn(conn, release_permit=False)
                    continue
                with self._lock:
                    last_used = self._conn_last_used.get(id(conn), 0.0)
                idle_s = time.monotonic() - last_used
                if idle_s >= self._ping_idle_seconds:
                    ping_fn = getattr(conn, 'ping', None)
                    if callable(ping_fn):
                        try:
                            ping_fn(False)
                        except Exception:
                            self._discard_conn(conn, release_permit=False)
                            continue
                return conn
        except BaseException:
            try:
                self._conn_sem.release()
            except ValueError:
                pass
            raise

    def _checkin(self, conn) -> None:
        pooled = False
        with self._lock:
            if not self._closed:
                self._conn_last_used[id(conn)] = time.monotonic()
                try:
                    self._pool.put_nowait(conn)
                    pooled = True
                except queue.Full:
                    pass
        if pooled:
            try:
                self._conn_sem.release()
            except ValueError:
                pass
            return
        self._discard_conn(conn, release_permit=True)

    def init_schema(self) -> None:
        ddl_text = MYSQL_SCHEMA_PATH.read_text(encoding='utf-8')
        conn = self._checkout()
        try:
            with conn.cursor() as cur:
                for stmt in ddl_text.split(';'):
                    cleaned = '\n'.join(
                        ln for ln in stmt.splitlines() if not ln.strip().startswith('--')
                    ).strip()
                    if cleaned:
                        cur.execute(cleaned)
                # 兼容存量旧表增量升级（不使用 MySQL 8.0/MariaDB 差异化的 ADD COLUMN IF NOT EXISTS，采用 SHOW COLUMNS 探测以兼容 MySQL 5.6/5.7/8.0）
                try:
                    cur.execute('SHOW COLUMNS FROM hx_mq_outbox')
                    col_rows = cur.fetchall() or ()
                    col_names = {
                        str(r.get('Field') if isinstance(r, dict) else r[0])
                        for r in col_rows
                        if r
                    }
                    for col_n, col_def in (
                        ('send_time_ms', 'BIGINT NOT NULL DEFAULT 0'),
                        ('kafka_partition', 'INT NULL'),
                        ('kafka_offset', 'BIGINT NULL'),
                    ):
                        if col_names and col_n not in col_names:
                            cur.execute(f'ALTER TABLE hx_mq_outbox ADD COLUMN {col_n} {col_def}')
                except Exception:
                    pass
            commit_fn = getattr(conn, 'commit', None)
            if callable(commit_fn):
                commit_fn()
            # 存量库补列：先探测列是否存在，缺失时 ALTER TABLE（MySQL DDL 自动提交）
            for table, column, _sqlite_ddl, mysql_ddl in SCHEMA_COLUMN_MIGRATIONS:
                exists = True
                try:
                    with conn.cursor() as cur:
                        cur.execute(f'SELECT {column} FROM {table} LIMIT 0')
                        cur.fetchall()
                except Exception:
                    exists = False
                    rollback_fn = getattr(conn, 'rollback', None)
                    if callable(rollback_fn):
                        try:
                            rollback_fn()
                        except Exception:
                            pass
                if not exists:
                    with conn.cursor() as cur:
                        cur.execute(mysql_ddl)
                    if callable(commit_fn):
                        commit_fn()
            # 增量索引补齐（兼容 MySQL 5.6/5.7/8.0 无 CREATE INDEX IF NOT EXISTS 语法，以及离线 SQLite 模拟驱动）
            for table, index_name, _sqlite_ddl, mysql_ddl in SCHEMA_INDEX_MIGRATIONS:
                idx_exists = False
                try:
                    with conn.cursor() as cur:
                        cur.execute(f'SHOW INDEX FROM {table}')
                        idx_rows = cur.fetchall() or ()
                        existing_idx = {
                            str(r.get('Key_name') if isinstance(r, dict) else (r[2] if len(r) > 2 else ''))
                            for r in idx_rows
                            if r
                        }
                        idx_exists = index_name in existing_idx
                except Exception:
                    rollback_fn = getattr(conn, 'rollback', None)
                    if callable(rollback_fn):
                        try:
                            rollback_fn()
                        except Exception:
                            pass
                    idx_exists = False
                if not idx_exists:
                    try:
                        with conn.cursor() as cur:
                            cur.execute(mysql_ddl)
                        if callable(commit_fn):
                            commit_fn()
                    except Exception as exc:
                        code = exc.args[0] if exc.args else None
                        msg = str(exc).lower()
                        if code == 1061 or 'duplicate key name' in msg or 'already exists' in msg:
                            rollback_fn = getattr(conn, 'rollback', None)
                            if callable(rollback_fn):
                                try:
                                    rollback_fn()
                                except Exception:
                                    pass
                        else:
                            raise
        finally:
            self._checkin(conn)

    @contextmanager
    def transaction(self, *, write: bool = True):
        conn = self._checkout()
        try:
            begin_fn = getattr(conn, 'begin', None)
            if callable(begin_fn):
                begin_fn()
            cur = conn.cursor()
        except BaseException:
            self._discard_conn(conn, release_permit=True)
            raise
        discard = False
        try:
            yield _MySQLCursorAdapter(cur)
            conn.commit()
        except BaseException:
            discard = True
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            try:
                cur.close()
            except Exception:
                pass
            if discard:
                self._discard_conn(conn, release_permit=True)
            else:
                self._checkin(conn)

    def upsert_sql(
        self,
        table: str,
        cols: list[str],
        pk_cols: list[str],
        update_cols: list[str],
        coalesce_cols: tuple[str, ...] = (),
    ) -> str:
        if not self._version_probed:
            conn = self._checkout()
            self._checkin(conn)
        col_list = ', '.join(cols)
        phs = ', '.join(['?'] * len(cols))
        if not update_cols and not coalesce_cols:
            first_pk = pk_cols[0]
            return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON DUPLICATE KEY UPDATE {first_pk}={first_pk}'
        if not self._use_row_alias:
            updates = ', '.join(
                [f'{c}=VALUES({c})' for c in update_cols]
                + [f"{c}=COALESCE(NULLIF(VALUES({c}), ''), {c})" for c in coalesce_cols]
            )
            return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) ON DUPLICATE KEY UPDATE {updates}'
        updates = ', '.join(
            [f'{c}=_new.{c}' for c in update_cols]
            + [f"{c}=COALESCE(NULLIF(_new.{c}, ''), {table}.{c})" for c in coalesce_cols]
        )
        return f'INSERT INTO {table} ({col_list}) VALUES ({phs}) AS _new ON DUPLICATE KEY UPDATE {updates}'

    def for_update_suffix(self) -> str:
        return ' FOR UPDATE'

    def for_update_skip_locked_suffix(self) -> str:
        """原生 MySQL >= 8.0.1 用 `FOR UPDATE SKIP LOCKED`（并发领取互不阻塞）；其它引擎/旧版本退回 `FOR UPDATE`，正确性由 CAS UPDATE 保证。"""
        if not self._version_probed:
            conn = self._checkout()
            self._checkin(conn)
        if self.compat_mode in ('legacy', 'conservative', '5.5', '5.6', '5.7', 'mariadb', 'oceanbase', 'tidb'):
            return ' FOR UPDATE'
        ver_tuple, vendor = parse_mysql_server_version(self.server_version)
        if vendor == 'mysql' and ver_tuple >= (8, 0, 1):
            return ' FOR UPDATE SKIP LOCKED'
        return ' FOR UPDATE'

    def display_target(self) -> str:
        host = self._opts.get('host', 'mysql')
        port = self._opts.get('port', 3306)
        db = self._opts.get('database', 'huaxia')
        user = self._opts.get('user', 'app')
        return f'mysql://{user}@{host}:{port}/{db}'

    def close(self) -> None:
        # 已借出的连接先完成提交或回滚，避免业务事务中途被关闭。
        idle = []
        with self._lock:
            self._closed = True
            while True:
                try:
                    idle.append(self._pool.get_nowait())
                except queue.Empty:
                    break
        for conn in idle:
            self._discard_conn(conn)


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


def _extract_structured_inquiries(
    domain: str,
    session_id: str,
    session_epoch: str,
    turn_no: int,
    message: dict,
    ui_view: dict,
    engine_result: dict,
) -> tuple[list[dict], list[dict]]:
    """从单轮解析产出中提取结构化询价单/成交单 (`hx_inquiries`) 与要素修改轨迹 (`hx_inquiry_revisions`)。"""
    mid = str(message.get('message_id') or '')
    now_s = utc_now_iso()
    inquiries_rows: list[dict] = []
    revisions_rows: list[dict] = []

    if domain == 'spot_bond':
        cur_inqs = merge_inquiry_results(engine_result.get('current_results'), engine_result.get('final_results'))
        deals = [x for x in (engine_result.get('deal_results') or []) if isinstance(x, dict)]
        seen_ids: set[str] = set()

        for iid, inq in cur_inqs.items():
            if inquiry_turn_status(inq, engine_result, mid) is False:
                continue
            seen_ids.add(iid)
            fields = {**inq, **inq['fields']} if isinstance(inq.get('fields'), dict) else inq
            focus = ui_view if ui_view.get('inquiry_id') == iid else {}
            # K5: 询价单不承载成交（matched 待成交也不算成交），成交仅由独立 deal_id 行记录（is_deal=1）
            is_d = 0
            direction = fields.get('our_direction') or focus.get('our_direction') or ''
            target = 'ofr' if direction == 'bid' else 'bid'
            y_val = next((v for v in (
                fields.get('highlighted_target_yield_pct'), fields.get(f'{target}_yield_pct'),
                fields.get('counter_yield_pct'), fields.get('yield_pct'), fields.get('ofr_yield_pct'),
                fields.get('bid_yield_pct'), focus.get('ofr_yield_pct'), focus.get('bid_yield_pct'),
            ) if v is not None), None)
            v_val = next((v for v in (
                fields.get('volume_wan'), fields.get('ofr_volume_wan'), fields.get('bid_volume_wan'),
                fields.get('counter_volume_wan'),
            ) if v is not None), None)
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': iid[:64],
                'session_epoch': session_epoch,
                'inquiry_status': str(inq.get('status') or focus.get('inquiry_status') or 'active')[:64],
                'direction': str(direction)[:64],
                'bond_code': str(fields.get('bond_code') or focus.get('bond_code') or '')[:64],
                'market': str(fields.get('market') or focus.get('market') or '')[:32],
                'bond_name': str(fields.get('bond_name') or fields.get('symbol') or focus.get('bond_name') or '')[:250],
                'tenor': str(fields.get('remaining_tenor') or fields.get('tenor_raw') or '')[:64],
                'rate_or_yield': float(y_val) if isinstance(y_val, (int, float)) else None,
                'volume_or_amount_wan': float(v_val) if isinstance(v_val, (int, float)) else None,
                'our_account': str(fields.get('our_account_raw') or focus.get('our_account_raw') or '')[:250],
                'counterparty_account': str(fields.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(fields.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': is_d,
                'version': int(inq.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(inq),
                'now_s': now_s,
            })

        for d_idx, dl in enumerate(deals):
            did_id = str(dl.get('deal_id') or dl.get('inquiry_id') or f'deal-{mid}-{d_idx + 1}').strip()[:64]
            if not did_id or did_id in seen_ids:
                continue
            seen_ids.add(did_id)
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': did_id,
                'session_epoch': session_epoch,
                'inquiry_status': str(dl.get('confirmation_stage') or 'formal_ticket')[:64],
                'direction': str(dl.get('our_direction') or ui_view.get('our_direction') or '')[:64],
                'bond_code': str(dl.get('bond_code') or ui_view.get('bond_code') or '')[:64],
                'market': str(dl.get('market') or ui_view.get('market') or '')[:32],
                'bond_name': str(dl.get('bond_name') or ui_view.get('bond_name') or '')[:250],
                'tenor': str(dl.get('remaining_tenor') or '')[:64],
                'rate_or_yield': float(dl['yield_pct']) if isinstance(dl.get('yield_pct'), (int, float)) else None,
                'volume_or_amount_wan': float(dl['volume_wan']) if isinstance(dl.get('volume_wan'), (int, float)) else None,
                'our_account': str(ui_view.get('our_account_raw') or '')[:250],
                'counterparty_account': '',
                'counterparty_institution': str(dl.get('counterparty') or message.get('counterparty_name') or '')[:250],
                'is_deal': 1,
                'version': 1,
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(dl),
                'now_s': now_s,
            })

        for am_idx, am in enumerate(ui_view.get('amendments') or []):
            if not isinstance(am, dict):
                continue
            target_iid = str(am.get('inquiry_id') or am.get('target_id') or ui_view.get('inquiry_id') or f'inq-{turn_no}')
            ver = int(am.get('version') or turn_no)
            rev_key = hashlib.sha256(f'{domain}|{session_id}|{session_epoch}|{target_iid}|{mid}|{am_idx}'.encode('utf-8')).hexdigest()
            revisions_rows.append({
                'revision_key': rev_key,
                'domain': domain,
                'session_id': session_id,
                'inquiry_id': target_iid,
                'session_epoch': session_epoch,
                'version': ver,
                'turn_no': turn_no,
                'message_id': mid,
                'summary': str(am.get('summary') or '现券要素更新'),
                'operations_json': _json_dumps(am.get('operations') or []),
                'created_at': now_s,
            })
    else:
        for iid, m_inq in merge_inquiry_results(ui_view.get('money_inquiries')).items():
            touched = inquiry_turn_status(m_inq, engine_result, mid)
            if touched is False or (touched is None and m_inq.get('state_only')):
                continue
            r_val = m_inq.get('rate_pct')
            a_val = m_inq.get('amount_wan')
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': iid[:64],
                'session_epoch': session_epoch,
                'inquiry_status': str(m_inq.get('status') or '')[:64],
                'direction': str(m_inq.get('huaxia_repo_direction') or m_inq.get('funding_direction') or '')[:64],
                'bond_code': '',
                'market': '',
                'bond_name': '',
                'tenor': str(m_inq.get('tenor') or '')[:64],
                'rate_or_yield': float(r_val) if isinstance(r_val, (int, float)) else None,
                'volume_or_amount_wan': float(a_val) if isinstance(a_val, (int, float)) else None,
                'our_account': str(m_inq.get('our_account_raw') or '')[:250],
                'counterparty_account': str(m_inq.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(m_inq.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': 0,
                'version': int(m_inq.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(m_inq),
                'now_s': now_s,
            })

        for d_idx, r_dl in enumerate(engine_result.get('deal_results') or []):
            if not isinstance(r_dl, dict):
                continue
            rd_id = str(r_dl.get('deal_id') or f'rd-{mid}-{d_idx + 1}').strip()[:64]
            if not rd_id:
                continue
            rdf = r_dl.get('fields') if isinstance(r_dl.get('fields'), dict) else r_dl
            r_val = rdf.get('rate_pct')
            a_val = rdf.get('amount_wan')
            inquiries_rows.append({
                'domain': domain,
                'session_id': session_id[:110],
                'inquiry_id': rd_id,
                'session_epoch': session_epoch,
                'inquiry_status': str(r_dl.get('status') or 'confirmed')[:64],
                'direction': str(rdf.get('huaxia_repo_direction') or rdf.get('funding_direction') or '')[:64],
                'bond_code': '',
                'market': '',
                'bond_name': '',
                'tenor': str(rdf.get('tenor') or '')[:64],
                'rate_or_yield': float(r_val) if isinstance(r_val, (int, float)) else None,
                'volume_or_amount_wan': float(a_val) if isinstance(a_val, (int, float)) else None,
                'our_account': str(rdf.get('our_account_raw') or '')[:250],
                'counterparty_account': str(rdf.get('counterparty_account_raw') or '')[:250],
                'counterparty_institution': str(rdf.get('counterparty_institution_raw') or message.get('counterparty_name') or '')[:250],
                'is_deal': 1,
                'version': int(r_dl.get('version') or 1),
                'last_message_id': mid[:191],
                'payload_json': _json_dumps(r_dl),
                'now_s': now_s,
            })

        for am_idx, am in enumerate(ui_view.get('money_amendments') or []):
            if not isinstance(am, dict):
                continue
            target_iid = str(am.get('target_id') or ui_view.get('inquiry_id') or f'inq-{turn_no}')
            ver = int(am.get('version') or turn_no)
            rev_key = hashlib.sha256(f'{domain}|{session_id}|{session_epoch}|{target_iid}|{mid}|{am_idx}'.encode('utf-8')).hexdigest()
            revisions_rows.append({
                'revision_key': rev_key,
                'domain': domain,
                'session_id': session_id,
                'inquiry_id': target_iid,
                'session_epoch': session_epoch,
                'version': ver,
                'turn_no': turn_no,
                'message_id': mid,
                'summary': str(am.get('summary') or '资金要素更新'),
                'operations_json': _json_dumps(am.get('operations') or []),
                'created_at': now_s,
            })

    return inquiries_rows, revisions_rows


class UnifiedRelationalStore:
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

    def init_schema(self) -> None:
        # 同名错误索引绝不能等到会话回填后才发现。只允许本次升级补齐缺项。
        with self._driver.transaction(write=False) as cur:
            self.check_queue_indexes(cur, allow_missing=True)
        self._driver.init_schema()
        with self._driver.transaction(write=False) as cur:
            self.check_queue_indexes(cur)
            plan = self.session_scope_migration_plan(cur)
            recover_quota = self.legacy_quota_recovery_count(cur)
        if plan['add_legacy_column']:
            # MySQL DDL 隐式提交。回填必须另开事务，不能让后续逐行更新落到自动提交。
            with self._driver.transaction(write=True) as cur:
                cur.execute(LEGACY_SCOPE_COLUMN_DDL)
        if plan['empty'] or plan['legacy'] or plan['add_unique_index']:
            with self._driver.transaction(write=True) as cur:
                self._migrate_session_scopes(cur, plan)
        if recover_quota:
            with self._driver.transaction(write=True) as cur:
                # 旧库只保留末次错误，无法复原每次拒绝。以累计次数作为一次性豁免基数，
                # 保留总次数、错误、冷却时间及已完成的记录，标记和更新必须同事务提交。
                if self.legacy_quota_recovery_count(cur):
                    cur.execute('UPDATE hx_qidian_messages SET quota_attempts=attempts WHERE '
                                + LEGACY_QUOTA_PENDING + ' AND quota_attempts=0')
                    restored = cur.rowcount
                    if restored:
                        cur.execute('INSERT INTO hx_runtime_configs (config_key, config_json, updated_at) VALUES (?, ?, ?)',
                                    (LEGACY_QUOTA_MARKER, _json_dumps({'restored': restored}), utc_now_iso()))

    @staticmethod
    def legacy_quota_recovery_count(cur, *, has_counter=True, has_configs=True) -> int:
        if has_configs:
            cur.execute('SELECT 1 FROM hx_runtime_configs WHERE config_key=?', (LEGACY_QUOTA_MARKER,))
            if cur.fetchone():
                return 0
        cur.execute('SELECT COUNT(*) AS n FROM hx_qidian_messages WHERE ' + LEGACY_QUOTA_PENDING
                    + (' AND quota_attempts=0' if has_counter else ''))
        return int(cur.fetchone()['n'])

    def _table_indexes(self, cur, table: str) -> dict:
        """读取完整索引的唯一性和有序列，部分索引、前缀索引不能替代完整约束。"""
        if self.dialect == 'mysql':
            try:
                cur.execute(f'SHOW INDEX FROM {table}')
            except sqlite3.OperationalError:
                # SQLite 兼容驱动无 SHOW INDEX。真实 MySQL 的权限或连接错误直接上抛。
                pass
            else:
                grouped = {}
                for row in cur.fetchall():
                    grouped.setdefault(row['Key_name'], []).append(row)
                result = {}
                for name, parts in grouped.items():
                    parts.sort(key=lambda part: int(part['Seq_in_index']))
                    cols = tuple(
                        part['Column_name'] if part.get('Sub_part') is None
                        and part.get('Collation') != 'D' and part.get('Index_type', 'BTREE') == 'BTREE'
                        and part.get('Visible', 'YES') == 'YES' else None
                        for part in parts
                    )
                    result[name] = (int(parts[0]['Non_unique']) == 0, cols)
                return result
        # 表值 PRAGMA 经普通 SELECT 刷新 WAL 只读连接的结构快照，避免重用建表前的缓存。
        cur.execute('SELECT * FROM pragma_index_list(?)', (table,))
        result = {}
        for index in cur.fetchall():
            name = index['name']
            cur.execute('SELECT * FROM pragma_index_xinfo(?) WHERE "key"=1 ORDER BY seqno', (name,))
            cols = tuple(row['name'] if not row['desc'] and row['coll'] == 'BINARY' else None
                         for row in cur.fetchall())
            result[name] = (bool(index['unique']), () if index.get('partial') else cols)
        return result

    def check_queue_indexes(self, cur, *, allow_missing=False) -> None:
        try:
            indexes = self._table_indexes(cur, 'hx_qidian_messages')
        except Exception as exc:
            # 新建 MySQL 库在建表前 SHOW INDEX 返回 ER_NO_SUCH_TABLE。权限和其他故障照常上报。
            if allow_missing and self.dialect == 'mysql' and exc.args[:1] == (1146,):
                return
            raise
        for name, columns in REQUIRED_QUEUE_INDEXES.items():
            if allow_missing and name not in indexes:
                continue
            if indexes.get(name) != (False, columns):
                reason = 'DB_MIGRATION_CONFLICT' if name in indexes else 'DB_MIGRATION_REQUIRED'
                raise RuntimeError(f"{reason}:hx_qidian_messages.{name}({','.join(columns)})")

    @staticmethod
    def _scope_updates(cur, missing_column=False):
        # 按主键分页，只读取身份列。旧格式不等同于错误归属的标准键。
        column = 'NULL AS scope_key' if missing_column else 'scope_key'
        after = ()
        while True:
            where = ' WHERE (domain, session_id) > (?, ?)' if after else ''
            cur.execute(f'SELECT domain, session_id, {column} FROM hx_sessions' + where
                        + ' ORDER BY domain, session_id LIMIT 512', after)
            rows = cur.fetchall()
            for row in rows:
                domain, sid = row['domain'], row['session_id']
                if not domain or not sid or not domain.strip() or not sid.strip():
                    raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:EMPTY_IDENTITY')
                expected = make_scope_key(domain, sid)
                key = row['scope_key']
                if key == expected:
                    continue
                if key and (not isinstance(key, str) or re.fullmatch(r'[a-fA-F0-9]{64}', key)):
                    raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:WRONG_OWNER')
                yield domain, sid, key, expected
            if len(rows) < 512:
                break
            after = (rows[-1]['domain'], rows[-1]['session_id'])

    def session_scope_migration_plan(self, cur, *, missing_column=False) -> dict:
        indexes = self._table_indexes(cur, 'hx_sessions')
        unique = (True, ('scope_key',)) in indexes.values()
        if not unique and 'uk_hx_sessions_scope' in indexes:
            raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:uk_hx_sessions_scope')
        plan = {'empty': 0, 'legacy': 0, 'add_legacy_column': False, 'add_unique_index': not unique}
        for _, _, key, _ in self._scope_updates(cur, missing_column):
            plan['legacy' if key else 'empty'] += 1
        if missing_column or not (plan['legacy'] or plan['empty']):
            return plan
        if self.dialect == 'mysql':
            cur.execute("SELECT 1 FROM information_schema.KEY_COLUMN_USAGE WHERE REFERENCED_TABLE_SCHEMA=DATABASE() "
                        "AND REFERENCED_TABLE_NAME='hx_sessions' AND REFERENCED_COLUMN_NAME='scope_key' LIMIT 1")
        else:
            cur.execute("""SELECT 1 FROM sqlite_master m JOIN pragma_foreign_key_list(m.name) fk
                           WHERE m.type='table' AND fk."table"='hx_sessions' AND fk."to"='scope_key' LIMIT 1""")
        if cur.fetchone():
            raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:FOREIGN_KEY')
        if plan['legacy']:
            cur.execute("SELECT 1 FROM hx_sessions WHERE scope_key<>'' GROUP BY scope_key HAVING COUNT(*)>1 LIMIT 1")
            if cur.fetchone():
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:DUPLICATE_LEGACY')
            if self.dialect == 'mysql':
                cur.execute("SELECT 1 FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() "
                            "AND TABLE_NAME='hx_sessions' AND COLUMN_NAME='legacy_scope_key'")
            else:
                cur.execute("SELECT 1 FROM pragma_table_info('hx_sessions') WHERE name='legacy_scope_key'")
            plan['add_legacy_column'] = cur.fetchone() is None
        return plan

    def _migrate_session_scopes(self, cur, plan: dict) -> None:
        for domain, sid, key, expected in self._scope_updates(cur):
            if key:
                cur.execute("UPDATE hx_sessions SET legacy_scope_key=scope_key, scope_key=? "
                            "WHERE domain=? AND session_id=? AND scope_key=? AND "
                            "(legacy_scope_key IS NULL OR legacy_scope_key=scope_key)", (expected, domain, sid, key))
            else:
                cur.execute("UPDATE hx_sessions SET scope_key=? WHERE domain=? AND session_id=? "
                            "AND (scope_key IS NULL OR scope_key='')", (expected, domain, sid))
            if cur.rowcount != 1:
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:ROW_CHANGED')
        if plan['add_unique_index']:
            # MySQL 的 DDL 会隐式提交，在此之前确认没有冲突，出错时可回滚本批回填。
            cur.execute('SELECT 1 FROM hx_sessions GROUP BY scope_key HAVING COUNT(*)>1 LIMIT 1')
            if cur.fetchone() is not None:
                raise RuntimeError('DB_MIGRATION_CONFLICT:hx_sessions.scope_key:DUPLICATE')
            cur.execute(UNIQUE_SCOPE_INDEX_DDL)

    def check_schema(self) -> dict:
        migrated_by_table: dict[str, list[str]] = {}
        for tbl, col, _sq, _my in SCHEMA_COLUMN_MIGRATIONS:
            migrated_by_table.setdefault(tbl, []).append(col)
        with self._driver.transaction(write=False) as cur:
            for tbl in ALL_UNIFIED_TABLES:
                cols = list(REQUIRED_TABLE_COLUMNS.get(tbl, ()))
                for col in migrated_by_table.get(tbl, ()):
                    if col not in cols:
                        cols.append(col)
                col_expr = ', '.join(cols) if cols else '1'
                cur.execute(f'SELECT {col_expr} FROM {tbl} LIMIT 0')
                cur.fetchall()
            if next(self._scope_updates(cur), None) is not None:
                raise RuntimeError('DB_MIGRATION_REQUIRED:hx_sessions.scope_key:BACKFILL')
            if (True, ('scope_key',)) not in self._table_indexes(cur, 'hx_sessions').values():
                raise RuntimeError('DB_MIGRATION_REQUIRED:hx_sessions.scope_key:UNIQUE')
            self.check_queue_indexes(cur)
        return {'ok': True, 'dialect': self.dialect, 'tables': list(ALL_UNIFIED_TABLES)}

    def close(self) -> None:
        self._driver.close()

    # ------------------------------------------------------------------
    # 1. 运行时配置持久化 (hx_runtime_configs)
    # ------------------------------------------------------------------
    def save_config(self, config_key: str, value: dict) -> None:
        now_s = utc_now_iso()
        sql = self._driver.upsert_sql(
            'hx_runtime_configs',
            ['config_key', 'config_json', 'updated_at'],
            ['config_key'],
            ['config_json', 'updated_at'],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, (config_key, _json_dumps(value), now_s))

    def load_config(self, config_key: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT config_json FROM hx_runtime_configs WHERE config_key=?', (config_key,))
            row = cur.fetchone()
            return _json_loads(row['config_json']) if row else None

    # ------------------------------------------------------------------
    # 2. 会话上下文与逐轮解析结果事务持久化 (hx_sessions / hx_messages / hx_inquiries / hx_downstream_outbox)
    # ------------------------------------------------------------------
    def record_turn_and_outbox(
        self,
        *,
        domain: str,
        session_id: str,
        our_party: str,
        counterparty: str,
        session_epoch: str,
        total_turns: int,
        state: dict | None,
        history: list[dict],
        states_by_date: dict,
        histories_by_date: dict,
        created_at: str,
        updated_at: str,
        turn_no: int,
        execution_engine: str,
        message: dict,
        ui_view: dict,
        engine_result: dict,
        occurred_at_ms: int = 0,
        outbox_drafts: list[dict] | None = None,
        images: list[dict] | None = None,
        parser_trace: dict | None = None,
        review_flags: list[dict] | None = None,
        review_status: str = '',
        mq_drafts: list[dict] | None = None,
        queue_claim: dict | None = None,
        sync_claim: tuple[str, str] | None = None,
        check_head: bool = False,
        im_last_order: tuple[int, int] | list[int] | None = None,
    ) -> set[str]:
        """同一事务提交会话、业务数据、HTTP / MQ Outbox 和异步消费结果。"""
        scope = make_scope_key(domain, session_id)
        version = int((state or {}).get('version') or total_turns)
        mid = str(message.get('message_id') or '')
        mkey = make_message_key(domain, session_id, session_epoch, mid)
        imm_sha = compute_immutable_message_sha256(message, images=images)
        seq = message.get('source_sequence')
        seq_int = seq if isinstance(seq, int) and not isinstance(seq, bool) else turn_no
        complete_int = 1 if bool(message.get('source_text_complete', True)) else 0
        proc_status = str(engine_result.get('processing_status') or ui_view.get('processing_status') or 'ok')
        elapsed_ms = float(ui_view.get('elapsed_ms') or 0.0)

        # 在获取写事务锁之前完成所有重 JSON 序列化与参数预处理，最大限度缩短写锁持有时间
        state_json = _json_dumps(state) if state is not None else None
        history_json = _json_dumps(history)
        states_by_date_json = _json_dumps(dict(states_by_date))
        histories_by_date_json = _json_dumps(dict(histories_by_date))
        msg_for_db = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
        message_json = _json_dumps(msg_for_db)
        ui_view_json = _json_dumps(ui_view)
        engine_result_json = _json_dumps(engine_result)
        rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
        snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
        reply_mid = str(message.get('reply_to_message_id') or rr.get('message_id') or (snap or {}).get('message_id') or '').strip()[:191]
        snap_json = _json_dumps(snap) if snap else None
        trace_json = _json_dumps(parser_trace) if isinstance(parser_trace, dict) else None
        sync_flags = [f for f in (review_flags or []) if isinstance(f, dict)]
        flags_json = _json_dumps(sync_flags) if sync_flags else None
        rev_status = str(review_status or '')[:16]

        turn_im_order: tuple[int, int] | None = None
        if im_last_order is not None and len(im_last_order) == 2:
            turn_im_order = (int(im_last_order[0]), int(im_last_order[1]))
        elif isinstance(message.get('im'), dict):
            im_meta = message['im']
            t_ms = im_meta.get('time_ms')
            s_seq = im_meta.get('message_seq')
            turn_im_order = (
                int(t_ms if t_ms is not None else occurred_at_ms),
                int(s_seq if s_seq is not None else seq_int),
            )
        turn_im_order_json = _json_dumps([turn_im_order[0], turn_im_order[1]]) if turn_im_order is not None else None

        session_cols = [
            'domain', 'session_id', 'scope_key', 'our_party', 'counterparty',
            'session_epoch', 'version', 'total_turns', 'state_json', 'history_json',
            'states_by_date_json', 'histories_by_date_json', 'im_last_order_json',
            'created_at', 'updated_at',
        ]
        sess_sql = self._driver.upsert_sql(
            'hx_sessions', session_cols,
            ['domain', 'session_id'],
            [
                'our_party', 'counterparty', 'session_epoch', 'version', 'total_turns',
                'state_json', 'history_json', 'states_by_date_json', 'histories_by_date_json', 'updated_at',
            ],
            coalesce_cols=('im_last_order_json',),
        )
        sess_insert_ignore_sql = (
            self._driver.upsert_sql('hx_sessions', session_cols, ['domain', 'session_id'], [])
            if (check_head or queue_claim is not None) and turn_no == 1 and not session_epoch
            else None
        )
        msg_sql = self._driver.upsert_sql(
            'hx_messages',
            [
                'message_key', 'domain', 'session_id', 'session_epoch', 'turn_no',
                'message_id', 'conversation_id', 'conversation_type', 'source_account_id',
                'sender_id', 'message_direction', 'message_time', 'occurred_at_ms',
                'source_sequence', 'content_type', 'raw_text', 'immutable_sha256',
                'source_text_complete', 'processing_status', 'execution_engine',
                'elapsed_ms', 'message_json', 'ui_view_json', 'engine_result_json', 'created_at',
                'reply_to_message_id', 'reply_snapshot_json',
                'parser_trace_json', 'review_flags_json', 'review_status',
            ],
            ['message_key'],
            [
                'turn_no', 'processing_status', 'execution_engine', 'elapsed_ms',
                'ui_view_json', 'engine_result_json', 'parser_trace_json', 'review_status',
            ],
            coalesce_cols=('reply_to_message_id', 'reply_snapshot_json', 'review_flags_json'),
        )
        inq_rows, rev_rows = _extract_structured_inquiries(
            domain, session_id, session_epoch, turn_no, message, ui_view, engine_result
        )
        inq_sql = self._driver.upsert_sql(
            'hx_inquiries',
            [
                'domain', 'session_id', 'inquiry_id', 'session_epoch', 'inquiry_status',
                'direction', 'bond_code', 'market', 'bond_name', 'tenor',
                'rate_or_yield', 'volume_or_amount_wan', 'our_account',
                'counterparty_account', 'counterparty_institution', 'is_deal',
                'version', 'last_message_id', 'payload_json', 'created_at', 'updated_at',
            ],
            ['domain', 'session_id', 'inquiry_id', 'session_epoch'],
            [
                'inquiry_status', 'direction', 'bond_code', 'market', 'bond_name',
                'tenor', 'rate_or_yield', 'volume_or_amount_wan', 'our_account',
                'counterparty_account', 'counterparty_institution', 'is_deal',
                'version', 'last_message_id', 'payload_json', 'updated_at',
            ],
        )
        rev_sql = self._driver.upsert_sql(
            'hx_inquiry_revisions',
            [
                'revision_key', 'domain', 'session_id', 'inquiry_id', 'session_epoch',
                'version', 'turn_no', 'message_id', 'summary', 'operations_json', 'created_at',
            ],
            ['revision_key'],
            ['version', 'summary', 'operations_json'],
        )
        outbox_sql = self._driver.upsert_sql(
            'hx_downstream_outbox',
            [
                'delivery_id', 'route', 'route_cn', 'domain', 'session_id', 'session_epoch',
                'turn_no', 'message_id', 'target_url', 'payload_json', 'status',
                'attempts', 'max_attempts', 'next_retry_at_ms', 'pushed_at', 'created_at', 'updated_at',
            ],
            ['delivery_id'],
            [],
        )
        prepared_outbox: list[tuple] = []
        if outbox_drafts:
            now_ms = epoch_ms_now()
            for item in outbox_drafts:
                prepared_outbox.append((
                    item['delivery_id'],
                    item['route'],
                    item.get('route_cn') or item['route'],
                    domain,
                    session_id,
                    session_epoch,
                    turn_no,
                    mid,
                    item.get('target_url') or '',
                    _json_dumps(item['payload']),
                    item.get('status') or 'pending',
                    int(item.get('attempts') or 0),
                    int(item.get('max_attempts') or 8),
                    int(item.get('next_retry_at_ms') or now_ms),
                    item.get('pushed_at') or updated_at,
                    updated_at,
                    updated_at,
                ))
        prepared_mq = [
            (draft, self._mq_outbox_param_tuple(draft))
            for draft in (mq_drafts or ())
        ]
        prepared_flags = (
            self._prepare_review_flag_rows(
                message_key=mkey,
                domain=domain,
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=mid,
                flags=sync_flags,
                review_run_id='',
                rule_version=str((parser_trace or {}).get('rule_version') or ''),
                now_s=updated_at,
            )
            if sync_flags
            else []
        )
        msg_params = (
            mkey,
            domain,
            session_id,
            session_epoch,
            turn_no,
            mid,
            str(message.get('conversation_id') or session_id),
            str(message.get('conversation_type') or 'single'),
            str(message.get('source_account_id') or our_party),
            str(message.get('sender_id') or ''),
            str(message.get('message_direction') or 'sent'),
            str(message.get('message_time') or updated_at),
            int(occurred_at_ms),
            int(seq_int),
            str(message.get('content_type') or 'text'),
            str(message.get('raw_text') or ''),
            imm_sha,
            complete_int,
            proc_status,
            execution_engine,
            elapsed_ms,
            message_json,
            ui_view_json,
            engine_result_json,
            updated_at,
            reply_mid,
            snap_json,
            trace_json,
            flags_json,
            rev_status,
        )

        inserted_mq = set()
        with self._driver.transaction(write=True) as cur:
            if sync_claim is not None:
                self.finish_sync_message(sync_claim, cursor=cur)
            if queue_claim is not None:
                if (queue_claim['domain'], queue_claim['session_id'], queue_claim['message_id']) != (domain, session_id, mid):
                    raise StorageConflictError('QUEUE_CLAIM_SCOPE_MISMATCH')
                if not self.finish_queued_qidian_message(queue_claim, cursor=cur):
                    raise StorageConflictError('QUEUE_LEASE_LOST')
            existing_im_raw: str | None = None
            existing_im_checked = False
            if check_head or queue_claim is not None:
                if sess_insert_ignore_sql is not None:
                    # 两台服务可同时创建首轮。先争用唯一键，避免对不存在的行加锁后同时写入。
                    cur.execute(
                        sess_insert_ignore_sql,
                        (domain, session_id, scope, our_party, counterparty, '', 0, 0, None,
                         '[]', '{}', '{}', None, created_at, updated_at),
                    )
                cur.execute(
                    'SELECT session_epoch, total_turns, im_last_order_json FROM hx_sessions WHERE domain=? AND session_id=?'
                    + self._driver.for_update_suffix(), (domain, session_id),
                )
                head = cur.fetchone() or {}
                if not head or (head.get('session_epoch') or '') != session_epoch:
                    raise StorageConflictError('SESSION_RESET_DURING_PARSE')
                if int(head.get('total_turns') or 0) != turn_no - 1:
                    raise StorageConflictError('QUEUE_SESSION_CHANGED' if queue_claim else 'SESSION_TURN_CHANGED')
                existing_im_raw = head.get('im_last_order_json')
                existing_im_checked = True
            eff_im_order_json = turn_im_order_json
            if turn_im_order is not None:
                if not existing_im_checked:
                    cur.execute(
                        'SELECT session_epoch, im_last_order_json FROM hx_sessions WHERE domain=? AND session_id=?',
                        (domain, session_id),
                    )
                    s_im = cur.fetchone()
                    if s_im and (s_im.get('session_epoch') or '') == session_epoch:
                        existing_im_raw = s_im.get('im_last_order_json')
                prev_ord = self._parse_im_order_json(existing_im_raw)
                if prev_ord is not None and prev_ord > turn_im_order:
                    eff_im_order_json = existing_im_raw
            cur.execute(
                sess_sql,
                (
                    domain,
                    session_id,
                    scope,
                    our_party,
                    counterparty,
                    session_epoch,
                    version,
                    total_turns,
                    state_json,
                    history_json,
                    states_by_date_json,
                    histories_by_date_json,
                    eff_im_order_json,
                    created_at,
                    updated_at,
                ),
            )
            cur.execute(msg_sql, msg_params)
            if prepared_flags:
                self._execute_prepared_review_flags(cur, prepared_flags)
            self._record_message_images(
                cur,
                domain=domain,
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=mid,
                images=images or [],
                reply_message_id=reply_mid,
                now_s=updated_at,
            )
            for ir in inq_rows:
                cur.execute(
                    inq_sql,
                    (
                        ir['domain'], ir['session_id'], ir['inquiry_id'], ir['session_epoch'],
                        ir['inquiry_status'], ir['direction'], ir['bond_code'], ir['market'],
                        ir['bond_name'], ir['tenor'], ir['rate_or_yield'], ir['volume_or_amount_wan'],
                        ir['our_account'], ir['counterparty_account'], ir['counterparty_institution'],
                        ir['is_deal'], ir['version'], ir['last_message_id'], ir['payload_json'],
                        ir['now_s'], ir['now_s'],
                    ),
                )
            for rr_row in rev_rows:
                cur.execute(
                    rev_sql,
                    (
                        rr_row['revision_key'], rr_row['domain'], rr_row['session_id'], rr_row['inquiry_id'],
                        rr_row['session_epoch'], rr_row['version'], rr_row['turn_no'], rr_row['message_id'],
                        rr_row['summary'], rr_row['operations_json'], rr_row['created_at'],
                    ),
                )
            for ob_params in prepared_outbox:
                cur.execute(outbox_sql, ob_params)
            for draft, mq_pre in prepared_mq:
                if draft.get('route') == 'repo_raw_message':
                    # 采集先行入队与解析重放可能有不同轮次，原始消息按同私聊、同源编号只记一次。
                    cur.execute(
                        "SELECT 1 FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                        "AND session_id=? AND message_id=? LIMIT 1",
                        (session_id, draft['message_id']),
                    )
                    if cur.fetchone() is not None:
                        continue
                if self.insert_mq_outbox_record_if_absent(draft, cursor=cur, _prepared=mq_pre):
                    inserted_mq.add(draft['mq_message_id'])
        return inserted_mq

    # ------------------------------------------------------------------
    # 2b. 图片元数据（hx_message_images）：body=本条消息原图，reply=被引消息原图指针。
    #     字节只在异步排队期间暂存（image_bytes），解析成功即清空；同步路径从不落字节。
    # ------------------------------------------------------------------
    def _image_upsert_sql(self) -> str:
        return self._driver.upsert_sql(
            'hx_message_images',
            [
                'image_key', 'domain', 'session_id', 'session_epoch', 'message_id', 'role', 'image_index',
                'source_message_id', 'sha256', 'size_bytes', 'media_type', 'status', 'storage',
                'created_at', 'updated_at',
            ],
            ['image_key'],
            ['session_epoch', 'sha256', 'size_bytes', 'media_type', 'status', 'updated_at'],
        )

    def _record_message_images(
        self,
        cur,
        *,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        images: list[dict],
        reply_message_id: str,
        now_s: str,
    ) -> None:
        sql = self._image_upsert_sql()
        for im in images:
            idx = int(im.get('image_index') or 0)
            cur.execute(sql, (
                make_image_key(domain, session_id, message_id, 'body', idx), domain, session_id, session_epoch,
                message_id, 'body', idx, message_id, str(im.get('sha256') or ''), int(im.get('size_bytes') or 0),
                str(im.get('media_type') or ''), str(im.get('status') or ''), 'none', now_s, now_s,
            ))
        if reply_message_id and reply_message_id != message_id:
            cur.execute(
                "SELECT image_index, sha256, size_bytes, media_type, status FROM hx_message_images "
                "WHERE domain=? AND session_id=? AND message_id=? AND role='body' ORDER BY image_index ASC",
                (domain, session_id, reply_message_id),
            )
            for row in cur.fetchall():
                idx = int(row['image_index'] or 0)
                cur.execute(sql, (
                    make_image_key(domain, session_id, message_id, 'reply', idx), domain, session_id, session_epoch,
                    message_id, 'reply', idx, reply_message_id, str(row['sha256'] or ''), int(row['size_bytes'] or 0),
                    str(row['media_type'] or ''), str(row['status'] or ''), 'pointer', now_s, now_s,
                ))

    def list_message_images(self, domain: str, session_id: str, message_id: str) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT message_id, role, image_index, source_message_id, sha256, size_bytes, media_type, status, storage, '
                'CASE WHEN image_bytes IS NULL THEN 0 ELSE 1 END AS has_bytes '
                'FROM hx_message_images WHERE domain=? AND session_id=? AND message_id=? ORDER BY role ASC, image_index ASC',
                (domain, session_id, message_id),
            )
            return [dict(r) for r in cur.fetchall()]

    @staticmethod
    def _body_image_metadata(cur, domain, session_id, epoch, mid):
        cur.execute("SELECT image_index,sha256,size_bytes,media_type,status FROM hx_message_images "
                    "WHERE domain=? AND session_id=? AND session_epoch=? AND message_id=? AND role='body' "
                    "ORDER BY image_index", (domain, session_id, epoch, mid))
        return [dict(row) for row in cur.fetchall()]

    def body_image_metadata(self, domain, session_id, epoch, mid):
        with self._driver.transaction(write=False) as cur:
            return self._body_image_metadata(cur, domain, session_id, epoch, mid)

    def load_message_record(self, domain: str, session_id: str, session_epoch: str, message_id: str) -> dict | None:
        """按 message_id 读取本会话（当前 epoch）某条已解析消息的原文与识别结果，供引用上下文使用。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT message_id, message_direction, raw_text, engine_result_json FROM hx_messages '
                'WHERE domain=? AND session_id=? AND session_epoch=? AND message_id=? ORDER BY turn_no DESC LIMIT 1',
                (domain, session_id, session_epoch, message_id),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return {
            'message_id': row['message_id'],
            'message_direction': row['message_direction'],
            'raw_text': row['raw_text'],
            'engine_result': _json_loads(row['engine_result_json'], {}),
        }

    def load_message_reply_columns(self, domain: str, session_id: str, message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT reply_to_message_id, reply_snapshot_json FROM hx_messages '
                'WHERE domain=? AND session_id=? AND message_id=? ORDER BY turn_no DESC LIMIT 1',
                (domain, session_id, message_id),
            )
            row = cur.fetchone()
        if row is None:
            return None
        return {
            'reply_to_message_id': row['reply_to_message_id'] or '',
            'reply_snapshot': _json_loads(row['reply_snapshot_json'], None),
        }

    def _stash_queued_images(self, cur, entry: dict, now_s: str) -> dict | None:
        """异步排队：把原图字节暂存到 hx_message_images，返回不含 base64 的 dispatch 副本（只留图片引用）。"""
        disp = entry.get('dispatch_payload')
        if not isinstance(disp, dict):
            return disp
        imgs = disp.get('original_images')
        if not isinstance(imgs, list) or not imgs:
            return disp
        sql = self._driver.upsert_sql(
            'hx_message_images',
            [
                'image_key', 'domain', 'session_id', 'session_epoch', 'message_id', 'role', 'image_index',
                'source_message_id', 'sha256', 'size_bytes', 'media_type', 'status', 'storage', 'image_bytes',
                'created_at', 'updated_at',
            ],
            ['image_key'],
            ['sha256', 'size_bytes', 'media_type', 'status', 'storage', 'image_bytes', 'updated_at'],
        )
        slim_imgs: list[dict] = []
        for idx, im in enumerate(imgs):
            if not isinstance(im, dict):
                slim_imgs.append(im)
                continue
            slim = {k: v for k, v in im.items() if k != 'data_base64'}
            raw_b = None
            if im.get('status') == 'available' and isinstance(im.get('data_base64'), str):
                try:
                    raw_b = base64.b64decode(im['data_base64'], validate=True)
                except Exception:
                    raw_b = None
            if raw_b is not None:
                slim['image_ref'] = 'hx_message_images'
            size = im.get('size_bytes')
            cur.execute(sql, (
                make_image_key(entry['domain'], entry['session_id'], entry['message_id'], 'body', idx),
                entry['domain'], entry['session_id'], '', entry['message_id'], 'body', idx, entry['message_id'],
                str(im.get('sha256') or ''), size if isinstance(size, int) and not isinstance(size, bool) else 0,
                str(im.get('media_type') or ''), str(im.get('status') or ''), 'queued' if raw_b is not None else 'none',
                raw_b, now_s, now_s,
            ))
            slim_imgs.append(slim)
        return {**disp, 'original_images': slim_imgs}

    def _rehydrate_queued_images(self, cur, claim_row: dict, disp: dict) -> dict:
        imgs = disp.get('original_images') if isinstance(disp, dict) else None
        if not isinstance(imgs, list) or not any(isinstance(im, dict) and im.get('image_ref') for im in imgs):
            return disp
        out_imgs: list = []
        for idx, im in enumerate(imgs):
            if not (isinstance(im, dict) and im.get('image_ref')):
                out_imgs.append(im)
                continue
            cur.execute(
                'SELECT image_bytes FROM hx_message_images WHERE image_key=?',
                (make_image_key(claim_row['domain'], claim_row['session_id'], claim_row['message_id'], 'body', idx),),
            )
            row = cur.fetchone()
            raw_b = row.get('image_bytes') if row else None
            if isinstance(raw_b, memoryview):
                raw_b = raw_b.tobytes()
            full = {k: v for k, v in im.items() if k != 'image_ref'}
            if isinstance(raw_b, (bytes, bytearray)) and raw_b:
                full['data_base64'] = base64.b64encode(bytes(raw_b)).decode('ascii')
            else:
                full['status'] = 'missing_original'
                full['reason'] = 'QUEUED_IMAGE_BYTES_UNAVAILABLE'
            out_imgs.append(full)
        return {**disp, 'original_images': out_imgs}

    def session_head(self, domain: str, session_id: str) -> tuple[str, int]:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT session_epoch, total_turns FROM hx_sessions WHERE domain=? AND session_id=?',
                        (domain, session_id))
            row = cur.fetchone() or {}
            return row.get('session_epoch') or '', int(row.get('total_turns') or 0)

    @staticmethod
    def _parse_im_order_json(raw: str | None) -> tuple[int, int] | None:
        if not raw:
            return None
        val = _json_loads(raw, None)
        if isinstance(val, (list, tuple)) and len(val) == 2:
            try:
                return (int(val[0]), int(val[1]))
            except (TypeError, ValueError):
                return None
        return None

    @staticmethod
    def _has_open_inquiries(state_obj) -> bool:
        if not isinstance(state_obj, dict):
            return False
        for item in state_obj.get('inquiries') or ():
            if isinstance(item, dict) and item.get('status') not in ('cancelled', 'filled', 'expired'):
                return True
        return False

    def peek_session_sticky_meta(self, domain: str, session_id: str) -> dict | None:
        """轻量探测会话活跃度：仅查 hx_sessions 主键，不加载 turns / outbox / business_rows。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT total_turns, state_json, states_by_date_json, updated_at '
                'FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            row = cur.fetchone()
        if row is None or int(row.get('total_turns') or 0) <= 0:
            return None
        has_open = self._has_open_inquiries(_json_loads(row.get('state_json'), None))
        if not has_open:
            sbd = _json_loads(row.get('states_by_date_json'), {})
            if isinstance(sbd, dict):
                has_open = any(self._has_open_inquiries(v) for v in sbd.values())
        return {
            'has_open': has_open,
            'updated_at': str(row.get('updated_at') or ''),
            'total_turns': int(row.get('total_turns') or 0),
        }

    def peek_session_sticky_active(self, domain: str, session_id: str) -> bool | None:
        """快速判断会话是否已有未结案询价：不存在或 0 轮返回 None，有未结案询价返回 True，否则 False。"""
        meta = self.peek_session_sticky_meta(domain, session_id)
        return None if meta is None else bool(meta['has_open'])

    def _session_deliveries(self, cur, domain, session_id, epoch, first, limit, *, before=None):
        sql = ('SELECT * FROM hx_downstream_outbox WHERE domain=? AND session_id=? AND session_epoch=? '
               'AND turn_no>=? ')
        params = [domain, session_id, epoch, first]
        if before is not None:
            sql += 'AND turn_no<? '
            params.append(before)
        sql += 'ORDER BY turn_no DESC, created_at DESC'
        if self.dialect == 'sqlite':
            # 测试台同轮的多份草稿共享时间戳。倒取最近记录后还要反转，平局时也须按写入顺序倒取。
            sql += ', rowid DESC'
        cur.execute(sql + ' LIMIT ?', (*params, max(1, int(limit))))
        return list(reversed(cur.fetchall()))

    def load_session(
        self,
        domain: str,
        session_id: str,
        *,
        max_turns: int = 200,
        max_outbox: int = 500,
    ) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT * FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            srow = cur.fetchone()
            if srow is None:
                return None
            epoch = srow['session_epoch'] or ''
            cur.execute(
                'SELECT * FROM hx_messages WHERE domain=? AND session_id=? AND session_epoch=? '
                'ORDER BY turn_no DESC LIMIT ?',
                (domain, session_id, epoch, max(1, int(max_turns))),
            )
            mrows = list(reversed(cur.fetchall()))
            if mrows:
                min_turn = int(mrows[0]['turn_no'] or 0)
                orows = self._session_deliveries(cur, domain, session_id, epoch, min_turn, max_outbox)
            else:
                orows = []

            # 优先直读 hx_sessions.im_last_order_json；旧库未落盘时仅做有界回扫，避免全表 LIKE 扫描。
            im_order = self._parse_im_order_json(srow.get('im_last_order_json'))
            fallback_scan_rows = None
            if im_order is None:
                total_turns = int(srow.get('total_turns') or 0)
                if total_turns > len(mrows):
                    cur.execute(
                        'SELECT occurred_at_ms, source_sequence, message_json FROM hx_messages '
                        'WHERE domain=? AND session_id=? AND session_epoch=? '
                        'ORDER BY turn_no DESC LIMIT 500',
                        (domain, session_id, epoch),
                    )
                    fallback_scan_rows = cur.fetchall()
        turns = self._restore_turns(domain, session_id, mrows, orows)
        session = self._restore_session(epoch, srow, turns)
        if im_order is None:
            scan_src = fallback_scan_rows if fallback_scan_rows is not None else mrows
            best: tuple[int, int] | None = None
            for mr in scan_src:
                raw_mj = mr.get('message_json') or ''
                if '"im":' not in raw_mj:
                    continue
                mj = _json_loads(raw_mj, {})
                if isinstance(mj, dict) and isinstance(mj.get('im'), dict):
                    cand = (int(mr.get('occurred_at_ms') or 0), int(mr.get('source_sequence') or 0))
                    if best is None or cand > best:
                        best = cand
            im_order = best
        if im_order is not None:
            session['im_last_order'] = im_order
        return session

    def load_earlier_turns(self, domain: str, session_id: str, epoch: str, before_turn: int) -> dict | None:
        """只读当前会话段中锚点之前的回执，不扩容解析器的热历史。"""
        size = 100
        with self._driver.transaction(write=False) as cur:
            # 首条必须仍为页面所持有的锚点。尾部多取一条判断是否还有上一页。
            cur.execute(
                'SELECT m.* FROM hx_messages m JOIN hx_sessions s ON s.domain=m.domain '
                'AND s.session_id=m.session_id AND s.session_epoch=m.session_epoch '
                'WHERE m.domain=? AND m.session_id=? AND m.session_epoch=? AND s.scope_key=? '
                'AND m.turn_no<=? ORDER BY m.turn_no DESC LIMIT ?',
                (domain, session_id, epoch, make_scope_key(domain, session_id), before_turn, size + 2),
            )
            found = cur.fetchall()
            if not found or found[0]['turn_no'] != before_turn:
                return None
            messages = list(reversed(found[1:size + 1]))
            deliveries = []
            if messages:
                deliveries = self._session_deliveries(
                    cur, domain, session_id, epoch, messages[0]['turn_no'], 500, before=before_turn,
                )
        return {
            'domain': domain, 'session_id': session_id, 'session_epoch': epoch,
            'turns': self._restore_turns(domain, session_id, messages, deliveries),
            'has_earlier': len(found) > size + 1,
        }

    def save_tester_reply(self, turn: dict, digest: str) -> None:
        """把提交后才产生的回执写入测试台消息的扩展信息，不触发第二次入库或投递。"""
        message = turn['message']
        key = make_message_key(turn['domain'], turn['session_id'], turn['session_epoch'], message['message_id'])
        extra = {k: turn[k] for k in (
            'target_parser', 'route_decision', 'business_rows', 'parser', 'risk_flags',
            'mq_deliveries', 'mq_event_id', 'workflow_id', 'workflow_run_id', 'workflow_attempts', 'used_llm',
        ) if k in turn}
        saved = {k: v for k, v in message.items() if k not in ('original_images', 'verified_files')}
        saved.update(_tester_request_sha256=digest, _tester_reply=extra)
        saved_json = _json_dumps(saved)
        with self._driver.transaction(write=True) as cur:
            cur.execute('UPDATE hx_messages SET message_json=? WHERE message_key=?', (saved_json, key))

    def load_tester_turn(self, domain: str, session_id: str, message_id: str) -> tuple[str, dict] | None:
        """只回读当前会话代次下的指定消息，不受历史列表截断或接收端重启影响。"""
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT m.* FROM hx_messages m JOIN hx_sessions s ON s.domain=m.domain '
                'AND s.session_id=m.session_id AND s.session_epoch=m.session_epoch '
                'WHERE m.domain=? AND m.session_id=? AND m.message_id=? AND s.scope_key=?',
                (domain, session_id, message_id, make_scope_key(domain, session_id)),
            )
            row = cur.fetchone()
            if row is None or row['message_id'] != message_id:
                return None
            epoch = row['session_epoch'] or ''
            cur.execute(
                'SELECT * FROM hx_downstream_outbox WHERE domain=? AND session_id=? AND session_epoch=? '
                'AND message_id=? ORDER BY created_at ASC' + (', rowid ASC' if self.dialect == 'sqlite' else ''),
                (domain, session_id, epoch, message_id),
            )
            deliveries = cur.fetchall()
        digest = _json_loads(row['message_json'], {}).get('_tester_request_sha256', '')
        turn = self._restore_turns(domain, session_id, [row], deliveries)[0]
        turn['session_epoch'] = epoch
        return digest, turn

    def _restore_turns(self, domain: str, session_id: str, mrows, orows) -> list[dict]:
        dlv_by_msg_turn: dict[tuple[int, str], list[dict]] = {}
        for orow in orows:
            key = (int(orow['turn_no'] or 0), str(orow['message_id']))
            dlv_by_msg_turn.setdefault(key, []).append(self._format_outbox_row(orow))

        turns: list[dict] = []
        for mr in mrows:
            t_no = int(mr['turn_no'])
            mid = str(mr['message_id'])
            exec_eng = mr['execution_engine'] or ''
            msg_obj = _json_loads(mr['message_json'], {})
            tester_digest = msg_obj.pop('_tester_request_sha256', None)
            tester_reply = msg_obj.pop('_tester_reply', None)
            eng_obj = _json_loads(mr['engine_result_json'], {})
            p_trace = _json_loads(mr.get('parser_trace_json'), None) if mr.get('parser_trace_json') else None
            r_flags = _json_loads(mr.get('review_flags_json'), []) if mr.get('review_flags_json') else []
            rev_st = mr.get('review_status') or ''

            combined_flags: list[dict] = []
            seen_fsigs: set[tuple[str, str, str, str]] = set()
            for fl in [*(r_flags if isinstance(r_flags, list) else []), *((p_trace or {}).get('risk_flags') or [])]:
                if not isinstance(fl, dict):
                    continue
                sig = (
                    str(fl.get('source') or ''),
                    str(fl.get('code') or ''),
                    str(fl.get('field') or ''),
                    str(fl.get('target_ref') or ''),
                )
                if sig not in seen_fsigs:
                    seen_fsigs.add(sig)
                    combined_flags.append(fl)

            if isinstance(p_trace, dict) and 'fast_path' in p_trace:
                fast_flag = bool(p_trace['fast_path'])
            else:
                fast_flag = not str(exec_eng).startswith('dify-http:')

            # 快照中的空列表同样是有效的当时结果。仅旧库缺少快照的历史才走兼容投影。
            recorded = (tester_reply or {}).get('business_rows', eng_obj.get('business_rows'))
            if isinstance(recorded, list):
                b_rows = recorded
            elif domain == 'spot_bond':
                from huaxia.bond_parser.business_view import build_bond_business_rows
                b_rows = build_bond_business_rows(
                    eng_obj,
                    message=msg_obj,
                    parser_trace=p_trace or {'fast_path': fast_flag},
                    review_flags=combined_flags,
                )
            else:
                from huaxia.repo_parser.business_view import build_repo_business_rows
                b_rows = build_repo_business_rows(
                    eng_obj,
                    message=msg_obj,
                    parser_trace=p_trace or {'fast_path': fast_flag},
                    review_flags=combined_flags,
                )

            turn_item = {
                'turn_no': t_no,
                'domain': domain,
                'session_id': session_id,
                'session_epoch': mr.get('session_epoch') or '',
                'execution_engine': exec_eng,
                'workflow_id': (p_trace or {}).get('workflow_id') or '',
                'workflow_run_id': (p_trace or {}).get('workflow_run_id') or (
                    exec_eng.split(':', 1)[1] if exec_eng.startswith('dify-http:') else ''
                ),
                'workflow_attempts': (p_trace or {}).get('workflow_attempts') or [],
                'used_llm': not fast_flag if 'fast_path' in (p_trace or {}) else None,
                'message': msg_obj,
                'ui_view': _json_loads(mr['ui_view_json'], {}),
                'downstream_deliveries': dlv_by_msg_turn.get((t_no, mid), []),
                'engine_result': eng_obj,
                'parser': {
                    'service': 'bond_parser' if domain == 'spot_bond' else 'repo_parser',
                    'driver': str((p_trace or {}).get('driver') or exec_eng.split(':', 1)[0]),
                    'fast_path': fast_flag,
                    'fast_path_label': '纯规则直出' if fast_flag else '大模型辅助',
                    'risk_flags': combined_flags,
                    'review_status': rev_st,
                },
                'business_rows': b_rows,
                'risk_flags': combined_flags,
            }
            if tester_reply:
                turn_item.update(tester_reply)
            elif tester_digest:
                turn_item['delivery_unconfirmed'] = True
            if mr.get('review_flags_json'):
                turn_item['review_flags'] = r_flags
            if rev_st:
                turn_item['review_status'] = rev_st
                if combined_flags and (not tester_reply or combined_flags != tester_reply.get('risk_flags')):
                    apply_turn_review(turn_item, combined_flags, rev_st)
            turns.append(turn_item)
        return turns

    @staticmethod
    def _restore_session(epoch, srow, turns) -> dict:
        raw_sbd = _json_loads(srow['states_by_date_json'], {})
        raw_hbd = _json_loads(srow['histories_by_date_json'], {})
        sbd = OrderedDict(raw_sbd.items()) if isinstance(raw_sbd, dict) else OrderedDict()
        hbd = OrderedDict((k, list(v)) for k, v in raw_hbd.items()) if isinstance(raw_hbd, dict) else OrderedDict()
        state = _json_loads(srow['state_json'], None)
        history = _json_loads(srow['history_json'], [])
        if srow['domain'] == 'money_market' and not sbd and isinstance(state, dict) and state.get('business_date'):
            day = state['business_date']
            sbd[day] = state
            hbd.setdefault(day, history)

        return {
            'domain': srow['domain'],
            'session_id': srow['session_id'],
            'our_party': srow['our_party'],
            'counterparty': srow['counterparty'],
            'session_epoch': epoch,
            'state': state,
            'history': history,
            'states_by_date': sbd,
            'histories_by_date': hbd,
            'turns': turns,
            'total_turns': int(srow['total_turns'] or len(turns)),
            'created_at': srow['created_at'],
            'updated_at': srow['updated_at'],
        }

    def list_sessions(self, *, domain: str | None = None, limit: int = 200, offset: int = 0) -> list[dict]:
        lim = max(1, min(int(limit), 1000))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            if domain:
                cur.execute(
                    'SELECT domain, session_id, our_party, counterparty, session_epoch, total_turns, created_at, updated_at '
                    'FROM hx_sessions WHERE domain=? ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                    (domain, lim, off),
                )
            else:
                cur.execute(
                    'SELECT domain, session_id, our_party, counterparty, session_epoch, total_turns, created_at, updated_at '
                    'FROM hx_sessions ORDER BY updated_at DESC LIMIT ? OFFSET ?',
                    (lim, off),
                )
            rows = cur.fetchall()
        return [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'our_party': r['our_party'],
                'counterparty': r['counterparty'],
                'turn_count': int(r['total_turns'] or 0),
                'session_epoch': r['session_epoch'] or '',
                'created_at': r['created_at'],
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]

    def reset_session(self, domain: str, session_id: str, new_epoch: str, *, purge: bool = False) -> bool:
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            # 和消费提交保持相同锁序。已在旧会话上开始的解析不得在重置后作为新首轮重放。
            # 保留原始收件和失败证据，不触碰其他会话和未领取的新消息。
            cur.execute(
                "SELECT message_id, source_id, batch_id, lease_id, attempts FROM hx_qidian_messages "
                "WHERE domain=? AND session_id=? AND status='queued' AND attempts>0"
                + self._driver.for_update_suffix(), (domain, session_id),
            )
            for row in cur.fetchall():
                claim = dict(row)
                if not claim['lease_id']:
                    # 已退避的旧一轮暂时没有持有人，在同一事务内认领并结束。
                    claim['lease_id'] = uuid.uuid4().hex
                    cur.execute("UPDATE hx_qidian_messages SET lease_id=? WHERE message_id=? "
                                "AND status='queued' AND lease_id IS NULL", (claim['lease_id'], claim['message_id']))
                self.finish_queued_qidian_message(claim, error='SESSION_RESET_DURING_PARSE',
                                                  max_attempts=1, cursor=cur)
            cur.execute(
                'SELECT session_id FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            exists = cur.fetchone() is not None
            if not exists:
                return False
            if purge:
                cur.execute('DELETE FROM hx_messages WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_inquiries WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_inquiry_revisions WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_message_images WHERE domain=? AND session_id=?', (domain, session_id))
                cur.execute('DELETE FROM hx_sessions WHERE domain=? AND session_id=?', (domain, session_id))
                return True
            cur.execute(
                'UPDATE hx_sessions SET session_epoch=?, version=0, total_turns=0, state_json=NULL, '
                'history_json=?, states_by_date_json=?, histories_by_date_json=?, im_last_order_json=NULL, updated_at=? '
                'WHERE domain=? AND session_id=?',
                (new_epoch, '[]', '{}', '{}', now_s, domain, session_id),
            )
            return True

    # ------------------------------------------------------------------
    # 3. 结构化业务数据查询 (GET /v1/messages, GET /v1/inquiries, GET /v1/inquiries/.../revisions)
    # ------------------------------------------------------------------
    def query_messages(
        self,
        *,
        domain: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        keyword: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
        if status:
            clauses.append('processing_status=?')
            args.append(status)
        if keyword:
            clauses.append('raw_text LIKE ?')
            args.append(f'%{keyword}%')
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))

        with self._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT COUNT(*) AS cnt FROM hx_messages{where_sql}', tuple(args))
            total = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute(
                f'SELECT domain, session_id, session_epoch, turn_no, message_id, message_direction, '
                f'sender_id, message_time, content_type, raw_text, processing_status, execution_engine, '
                f'elapsed_ms, ui_view_json, created_at FROM hx_messages{where_sql} '
                f'ORDER BY created_at DESC, turn_no DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        items = [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'session_epoch': r['session_epoch'],
                'turn_no': int(r['turn_no']),
                'message_id': r['message_id'],
                'message_direction': r['message_direction'],
                'sender_id': r['sender_id'],
                'message_time': r['message_time'],
                'content_type': r['content_type'],
                'raw_text': r['raw_text'],
                'processing_status': r['processing_status'],
                'execution_engine': r['execution_engine'],
                'elapsed_ms': float(r['elapsed_ms'] or 0),
                'ui_view': _json_loads(r['ui_view_json'], {}),
                'created_at': r['created_at'],
            }
            for r in rows
        ]
        return {'total': total, 'limit': lim, 'offset': off, 'items': items}

    def query_inquiries(
        self,
        *,
        domain: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        bond_code: str | None = None,
        is_deal: bool | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('i.domain=?')
            args.append(domain)
        if session_id:
            clauses.append('i.session_id=?')
            args.append(session_id)
        if status:
            clauses.append('i.inquiry_status=?')
            args.append(status)
        if bond_code:
            clauses.append('i.bond_code LIKE ?')
            args.append(f'%{bond_code}%')
        if is_deal is not None:
            clauses.append('i.is_deal=?')
            args.append(1 if is_deal else 0)
        # 默认仅关联会话当前活跃 epoch 的询价单
        join_sql = ' FROM hx_inquiries i INNER JOIN hx_sessions s ON i.domain=s.domain AND i.session_id=s.session_id AND i.session_epoch=s.session_epoch'
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))

        with self._driver.transaction(write=False) as cur:
            cur.execute(f'SELECT COUNT(*) AS cnt{join_sql}{where_sql}', tuple(args))
            total = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute(
                f'SELECT i.*{join_sql}{where_sql} ORDER BY i.updated_at DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        items = [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'inquiry_id': r['inquiry_id'],
                'inquiry_status': r['inquiry_status'],
                'direction': r['direction'],
                'bond_code': r['bond_code'],
                'market': r['market'],
                'bond_name': r['bond_name'],
                'tenor': r['tenor'],
                'rate_or_yield': r['rate_or_yield'],
                'volume_or_amount_wan': r['volume_or_amount_wan'],
                'our_account': r['our_account'],
                'counterparty_account': r['counterparty_account'],
                'counterparty_institution': r['counterparty_institution'],
                'is_deal': bool(r['is_deal']),
                'version': int(r['version'] or 1),
                'last_message_id': r['last_message_id'],
                'payload': _json_loads(r['payload_json'], {}),
                'created_at': r['created_at'],
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]
        return {'total': total, 'limit': lim, 'offset': off, 'items': items}

    def get_inquiry_revisions(self, domain: str, session_id: str, inquiry_id: str) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                'SELECT session_epoch FROM hx_sessions WHERE domain=? AND session_id=?',
                (domain, session_id),
            )
            srow = cur.fetchone()
            epoch = (srow or {}).get('session_epoch') or ''
            cur.execute(
                'SELECT * FROM hx_inquiry_revisions WHERE domain=? AND session_id=? AND inquiry_id=? AND session_epoch=? '
                'ORDER BY turn_no ASC, version ASC',
                (domain, session_id, inquiry_id, epoch),
            )
            rows = cur.fetchall()
        return [
            {
                'domain': r['domain'],
                'session_id': r['session_id'],
                'inquiry_id': r['inquiry_id'],
                'version': int(r['version']),
                'turn_no': int(r['turn_no']),
                'message_id': r['message_id'],
                'summary': r['summary'],
                'operations': _json_loads(r['operations_json'], []),
                'created_at': r['created_at'],
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # 4. 上游企点/QTrade 批次幂等账本、异步入队消费与采集席位管理
    # ------------------------------------------------------------------
    def _upgrade_legacy_message_digest(self, cur, source_id, entry, old_digest):
        """旧收件摘要未包含媒体。仅在原队列或原解析记录能够还原全部附加依据时升级。"""
        if old_digest not in entry.get('legacy_message_digests', ()):
            return False
        mid = entry['message_id']
        domain, session_id = entry['domain'], entry['session_id']
        cur.execute('SELECT dispatch_json FROM hx_qidian_messages WHERE message_id=? AND source_id=? '
                    'AND domain=? AND session_id=? AND immutable_sha256=?',
                    (mid, source_id, domain, session_id, old_digest))
        inbox = cur.fetchone()
        if not inbox:
            return False
        prior = _json_loads(inbox['dispatch_json'], None)
        images = None
        if prior is None:
            cur.execute('SELECT session_epoch,message_json FROM hx_messages WHERE domain=? AND session_id=? '
                        'AND message_id=? LIMIT 2', (domain, session_id, mid))
            rows = cur.fetchall()
            if len(rows) != 1:
                return False
            prior = _json_loads(rows[0]['message_json'], None)
            images = self._body_image_metadata(cur, domain, session_id, rows[0]['session_epoch'], mid)
        proposed = entry.get('dispatch_payload')
        if (not isinstance(prior, dict) or not isinstance(proposed, dict)
                or _immutable_evidence(prior, images) != _immutable_evidence(proposed)):
            return False
        cur.execute('UPDATE hx_qidian_messages SET immutable_sha256=? WHERE message_id=? AND immutable_sha256=?',
                    (entry['immutable_sha256'], mid, old_digest))
        return cur.rowcount == 1

    def precheck_or_enqueue_qidian_batch(
        self,
        *,
        source_id: str,
        batch_id: str,
        payload_sha256: str,
        status_meta: dict,
        observed_iso: str,
        msg_entries: list[dict],
        ingest_mode: str = 'sync',
    ) -> dict:
        """原子检查批次/消息防篡改幂等性；若为 `async` 模式则直接在事务内落库排队并立即返回。"""
        now_s = utc_now_iso()
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_suffix()

        with self._driver.transaction(write=True) as cur:
            cur.execute(
                f'SELECT payload_sha256, status FROM hx_qidian_batches WHERE source_id=? AND batch_id=?{lock_sfx}',
                (source_id, batch_id),
            )
            b_existing = cur.fetchone()
            if b_existing is not None:
                if b_existing['payload_sha256'] != payload_sha256:
                    raise BatchIdConflictError('BATCH_ID_CONFLICT')
                if b_existing['status'] in ('processed', 'queued'):
                    return {'duplicate_batch': True, 'to_dispatch': [], 'new_entries': []}

            # 整批预检 message_id 防篡改冲突（任何一条篡改则整批抛 409 回滚，绝不部分写入）
            existing_mids: set[str] = set()
            for entry in msg_entries:
                mid = entry['message_id']
                msha = entry['immutable_sha256']
                cur.execute(
                    f'SELECT immutable_sha256, status FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                    (mid,),
                )
                m_row = cur.fetchone()
                if m_row is not None:
                    if (m_row['immutable_sha256'] != msha and not self._upgrade_legacy_message_digest(
                            cur, source_id, entry, m_row['immutable_sha256'])):
                        raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                    if m_row['status'] in ('processed', 'queued'):
                        existing_mids.add(mid)

            new_entries: list[dict] = []
            to_dispatch: list[dict] = []
            seen_in_batch: set[str] = set()
            for entry in msg_entries:
                mid = entry['message_id']
                if mid in existing_mids or mid in seen_in_batch:
                    continue
                seen_in_batch.add(mid)
                new_entries.append(entry)
                if entry.get('dispatch_payload') is not None:
                    to_dispatch.append(entry['dispatch_payload'])

            if ingest_mode == 'async':
                b_sql = self._driver.upsert_sql(
                    'hx_qidian_batches',
                    ['source_id', 'batch_id', 'payload_sha256', 'ingest_mode', 'message_count', 'status', 'last_error', 'received_at', 'updated_at'],
                    ['source_id', 'batch_id'],
                    ['status', 'last_error', 'updated_at'],
                )
                cur.execute(
                    b_sql,
                    (
                        source_id,
                        batch_id,
                        payload_sha256,
                        'async',
                        len(msg_entries),
                        'queued' if to_dispatch else 'processed',
                        None,
                        now_s,
                        now_s,
                    ),
                )
                m_sql = self._driver.upsert_sql(
                    'hx_qidian_messages',
                    [
                        'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                        'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                        'status', 'attempts', 'available_at_ms', 'created_at', 'updated_at',
                    ],
                    ['message_id'],
                    ['status', 'updated_at'],
                )
                last_received = None
                for entry in new_entries:
                    disp = self._stash_queued_images(cur, entry, now_s)
                    # 同批同秒且未给来源序时保留原始入队顺序。毫秒级批次时间会让编号反向排序。
                    received = datetime.now(timezone.utc)
                    if last_received and received <= last_received:
                        received = last_received + timedelta(microseconds=1)
                    last_received = received
                    cur.execute(
                        m_sql,
                        (
                            entry['message_id'],
                            source_id,
                            batch_id,
                            entry['domain'],
                            entry['session_id'],
                            entry['immutable_sha256'],
                            int(entry.get('occurred_at_ms') or 0),
                            int(entry.get('source_sequence') or 0),
                            _json_dumps(disp) if disp is not None else None,
                            'queued' if disp is not None else 'processed',
                            0,
                            now_ms,
                            received.strftime('%Y-%m-%dT%H:%M:%S.%fZ'),
                            now_s,
                        ),
                    )
                self._upsert_collector_heartbeat(cur, source_id, status_meta, observed_iso, now_s)

            return {
                'duplicate_batch': False,
                'to_dispatch': to_dispatch,
                'new_entries': new_entries,
            }

    def finalize_sync_qidian_batch(
        self,
        *,
        source_id: str,
        batch_id: str,
        payload_sha256: str,
        message_count: int,
        status_meta: dict,
        observed_iso: str,
        new_entries: list[dict],
    ) -> None:
        now_s = utc_now_iso()
        b_sql = self._driver.upsert_sql(
            'hx_qidian_batches',
            ['source_id', 'batch_id', 'payload_sha256', 'ingest_mode', 'message_count', 'status', 'last_error', 'received_at', 'updated_at'],
            ['source_id', 'batch_id'],
            ['status', 'last_error', 'updated_at'],
        )
        m_sql = self._driver.upsert_sql(
            'hx_qidian_messages',
            [
                'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                'status', 'attempts', 'available_at_ms', 'created_at', 'updated_at',
            ],
            ['message_id'],
            ['status', 'updated_at'],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                b_sql,
                (source_id, batch_id, payload_sha256, 'sync', int(message_count), 'processed', None, now_s, now_s),
            )
            for entry in new_entries:
                cur.execute(
                    m_sql,
                    (
                        entry['message_id'],
                        source_id,
                        batch_id,
                        entry['domain'],
                        entry['session_id'],
                        entry['immutable_sha256'],
                        int(entry.get('occurred_at_ms') or 0),
                        int(entry.get('source_sequence') or 0),
                        None,
                        'processed',
                        1,
                        0,
                        now_s,
                        now_s,
                    ),
                )
            self._upsert_collector_heartbeat(cur, source_id, status_meta, observed_iso, now_s)

    def _upsert_collector_heartbeat(self, cur, source_id: str, status_meta: dict, observed_iso: str, now_s: str) -> None:
        lock_sfx = self._driver.for_update_suffix()
        cur.execute(f'SELECT observed_at, default_domain FROM hx_collector_sources WHERE source_id=?{lock_sfx}', (source_id,))
        prev = cur.fetchone()
        if prev and prev.get('observed_at'):
            try:
                prev_dt = datetime.fromisoformat(str(prev['observed_at']).replace('Z', '+00:00'))
                curr_dt = datetime.fromisoformat(str(observed_iso).replace('Z', '+00:00'))
                if curr_dt < prev_dt:
                    return
            except Exception:
                pass
        default_dom = (prev or {}).get('default_domain')
        c_sql = self._driver.upsert_sql(
            'hx_collector_sources',
            [
                'source_id', 'default_domain', 'account_id', 'client_running',
                'logged_in', 'online', 'capture_status', 'observed_at', 'status_json', 'updated_at',
            ],
            ['source_id'],
            [
                'account_id', 'client_running', 'logged_in', 'online',
                'capture_status', 'observed_at', 'status_json', 'updated_at',
            ],
        )
        cur.execute(
            c_sql,
            (
                source_id,
                default_dom,
                status_meta.get('account_id'),
                None if status_meta.get('client_running') is None else (1 if status_meta.get('client_running') else 0),
                None if status_meta.get('logged_in') is None else (1 if status_meta.get('logged_in') else 0),
                None if status_meta.get('online') is None else (1 if status_meta.get('online') else 0),
                status_meta.get('capture_status'),
                observed_iso,
                _json_dumps(status_meta),
                now_s,
            ),
        )

    @staticmethod
    def _prepare_review_flag_rows(
        *,
        message_key: str,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        review_run_id: str,
        rule_version: str,
        now_s: str,
    ) -> list[tuple]:
        prepared: list[tuple] = []
        for fl in flags:
            if not isinstance(fl, dict):
                continue
            src = str(fl.get('source') or 'F-D')[:16]
            code = str(fl.get('code') or 'UNKNOWN')[:64]
            fld = str(fl.get('field') or '')[:64]
            tref = str(fl.get('target_ref') or '')[:128]
            fkey = hashlib.sha256(f'{message_key}|{src}|{code}|{fld}|{tref}'.encode('utf-8')).hexdigest()
            prepared.append((
                fkey,
                message_key,
                domain,
                session_id,
                session_epoch,
                message_id,
                src,
                code,
                fld,
                tref,
                _json_dumps(fl['rule_value']) if 'rule_value' in fl and fl['rule_value'] is not None else None,
                _json_dumps(fl['suspected_value']) if 'suspected_value' in fl and fl['suspected_value'] is not None else None,
                str(fl.get('reason') or '')[:1024],
                str(review_run_id or fl.get('review_run_id') or '')[:128],
                str(rule_version or fl.get('rule_version') or '')[:64],
                str(fl.get('status') or 'open')[:16],
                str(fl.get('handled_by') or '')[:128],
                now_s,
                now_s,
            ))
        return prepared

    def _execute_prepared_review_flags(self, cur, prepared_rows: list[tuple]) -> None:
        flag_sql = self._driver.upsert_sql(
            'hx_review_flags',
            [
                'flag_key', 'message_key', 'domain', 'session_id', 'session_epoch', 'message_id',
                'source', 'code', 'field', 'target_ref', 'rule_value_json', 'suspected_value_json',
                'reason', 'review_run_id', 'rule_version', 'status', 'handled_by', 'created_at', 'updated_at',
            ],
            ['flag_key'],
            [
                'rule_value_json', 'suspected_value_json', 'reason',
                'review_run_id', 'rule_version', 'updated_at',
            ],
        )
        for params in prepared_rows:
            cur.execute(flag_sql, params)

    def _upsert_review_flag_rows(
        self,
        cur,
        *,
        message_key: str,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        review_run_id: str,
        rule_version: str,
        now_s: str,
    ) -> None:
        prepared = self._prepare_review_flag_rows(
            message_key=message_key,
            domain=domain,
            session_id=session_id,
            session_epoch=session_epoch,
            message_id=message_id,
            flags=flags,
            review_run_id=review_run_id,
            rule_version=rule_version,
            now_s=now_s,
        )
        if prepared:
            self._execute_prepared_review_flags(cur, prepared)

    def update_review_flags(
        self,
        *,
        domain: str,
        session_id: str,
        session_epoch: str,
        message_id: str,
        flags: list[dict],
        status: str,
        review_run_id: str = '',
        rule_version: str = '',
    ) -> bool:
        mkey = make_message_key(domain, session_id, session_epoch, message_id)
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        with self._driver.transaction(write=True) as cur:
            cur.execute(f'SELECT review_flags_json FROM hx_messages WHERE message_key=?{lock_sfx}', (mkey,))
            row = cur.fetchone()
            if row is None:
                return False
            existing = _json_loads(row.get('review_flags_json'), [])
            merged_by_sig: OrderedDict[tuple[str, str, str, str], dict] = OrderedDict()
            for item in [*(existing if isinstance(existing, list) else []), *(flags or [])]:
                if not isinstance(item, dict):
                    continue
                sig = (
                    str(item.get('source') or 'F-D'),
                    str(item.get('code') or ''),
                    str(item.get('field') or ''),
                    str(item.get('target_ref') or ''),
                )
                merged_by_sig[sig] = item
            merged_list = list(merged_by_sig.values())
            cur.execute(
                'UPDATE hx_messages SET review_flags_json=?, review_status=? WHERE message_key=?',
                (_json_dumps(merged_list) if merged_list else None, str(status or 'done')[:16], mkey),
            )
            if flags:
                self._upsert_review_flag_rows(
                    cur,
                    message_key=mkey,
                    domain=domain,
                    session_id=session_id,
                    session_epoch=session_epoch,
                    message_id=message_id,
                    flags=[f for f in flags if isinstance(f, dict)],
                    review_run_id=review_run_id,
                    rule_version=rule_version,
                    now_s=now_s,
                )
        return True

    def list_review_flags(
        self,
        *,
        domain: str | None = None,
        status: str | None = 'open',
        limit: int = 200,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if status:
            clauses.append('status=?')
            args.append(status)
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                f'SELECT * FROM hx_review_flags{where_sql} ORDER BY created_at DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            return [dict(r) for r in cur.fetchall()]

    def set_review_flag_status(self, flag_key: str, status: str, actor: str = '') -> bool:
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                'UPDATE hx_review_flags SET status=?, handled_by=?, updated_at=? WHERE flag_key=?',
                (str(status)[:16], str(actor)[:128], now_s, flag_key),
            )
            return bool(cur.rowcount)

    def find_ingress_receipt(self, key, session_id, message_id, *, native_key=None):
        """先读收件登记，再核对旧同步版本已写入的消息或原始流水，防止升级后再次解析。"""
        with self._driver.transaction(write=False) as cur:
            for ident in dict.fromkeys((key, native_key or key)):
                cur.execute('SELECT message_id, source_id, batch_id, immutable_sha256, domain, session_id, status, '
                            'occurred_at_ms, source_sequence, required_files_json, '
                            "CASE WHEN status='sync_pending' THEN dispatch_json ELSE NULL END AS sync_json "
                            'FROM hx_qidian_messages WHERE message_id=?', (ident,))
                row = cur.fetchone()
                if row is not None:
                    receipt = dict(row)
                    pending_files = _json_loads(receipt.pop('required_files_json'), None)
                    if isinstance(pending_files, dict):
                        receipt['repair'] = pending_files.get('repair')
                    elif isinstance(pending_files, list):
                        receipt['required_file_ids'] = pending_files
                    options = _json_loads(receipt.pop('sync_json'), {})
                    receipt['parse'] = options.get('parse', True)
                    return receipt
            cur.execute('SELECT domain, message_json FROM hx_messages WHERE message_id=? AND session_id=? '
                        'ORDER BY created_at ASC LIMIT 1', (message_id, session_id))
            prior = cur.fetchone()
            if prior:
                return {'domain': prior['domain'], 'session_id': session_id,
                        'legacy_turn': _json_loads(prior['message_json'], {})}
            # ix_hx_mq_outbox_session 的首列是业务域，不能只用会话号去查所有业务。
            cur.execute("SELECT payload_json FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                        "AND session_id=? AND message_id=? ORDER BY created_at ASC LIMIT 1", (session_id, message_id))
            raw = cur.fetchone()
            if raw:
                return {'domain': 'money_market', 'session_id': session_id,
                        'legacy_raw': _json_loads(raw['payload_json'], {}).get('data') or {}}
        return None

    def _check_ingress_alias(self, cur, key, other_key):
        """旧版自定义会话号与有序协议的原生键可能不同，必须在登记的同一写事务内核对。"""
        if not other_key or key == other_key:
            return
        cur.execute('SELECT status FROM hx_qidian_messages WHERE message_id=?'
                    + self._driver.for_update_suffix(), (other_key,))
        if cur.fetchone() is not None:
            raise StorageConflictError('INGRESS_RECHECK')

    def claim_sync_message(self, key, digest, domain, session_id, source_id, *, time_ms=0, native_key=None,
                           parse=True):
        """没有序号的兼容请求也要先登记身份。sync_pending 不交给异步队列消费。"""
        now, stamp, lease = epoch_ms_now(), utc_now_iso(), uuid.uuid4().hex
        columns = ['message_id', 'source_id', 'batch_id', 'domain', 'session_id', 'immutable_sha256',
                   'status', 'created_at', 'updated_at', 'occurred_at_ms', 'dispatch_json']
        with self._driver.transaction(write=True) as cur:
            cur.execute(self._driver.upsert_sql('hx_qidian_messages', columns, ['message_id'], []),
                        (key, source_id, 'legacy-sync', domain, session_id, digest, 'sync_pending', stamp, stamp, time_ms,
                         _json_dumps({'parse': bool(parse)})))
            self._check_ingress_alias(cur, key, native_key)
            cur.execute('SELECT batch_id, domain, immutable_sha256, status, lease_id, available_at_ms FROM hx_qidian_messages '
                        'WHERE message_id=?' + self._driver.for_update_suffix(), (key,))
            row = cur.fetchone()
            if row['batch_id'] != 'legacy-sync' or row['domain'] != domain:
                raise StorageConflictError('INGRESS_RECHECK')
            if row['immutable_sha256'] != digest:
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
            if row['status'] == 'processed':
                return None
            if row['status'] != 'sync_pending' or (row['lease_id'] and row['available_at_ms'] > now):
                raise StorageConflictError('SYNC_MESSAGE_BUSY')
            # 正常结束立即释放，进程中断后允许同一报文重新认领。旧持有人不能提交。
            cur.execute("UPDATE hx_qidian_messages SET lease_id=?, available_at_ms=?, updated_at=? "
                        "WHERE message_id=?", (lease, now + 600_000, stamp, key))
        return key, lease

    def finish_sync_message(self, claim, *, cursor=None, failed=False):
        if cursor is None:
            with self._driver.transaction(write=True) as cur:
                return self.finish_sync_message(claim, cursor=cur, failed=failed)
        cursor.execute("UPDATE hx_qidian_messages SET status=?, lease_id=NULL, available_at_ms=0, updated_at=?, "
                       "dispatch_json=CASE WHEN ?=1 THEN dispatch_json ELSE NULL END "
                       "WHERE message_id=? AND status='sync_pending' AND lease_id=?",
                       ('sync_pending' if failed else 'processed', utc_now_iso(), int(failed), *claim))
        if not failed and cursor.rowcount != 1:
            raise StorageConflictError('SYNC_MESSAGE_LEASE_LOST')

    def enqueue_im_message(
        self,
        *,
        source_id: str,
        message_id: str,
        domain: str,
        session_id: str,
        immutable_sha256: str,
        occurred_at_ms: int,
        source_sequence: int,
        dispatch_payload: dict,
        available_at_ms: int,
        sync_key: str | None = None,
        barrier_digest: str | None = None,
    ) -> str:
        """外部 IM 采集端单条消息入有序队列（复用 hx_qidian_messages）。

        返回 'queued' 或 'duplicate'；同 message_id 内容不同抛 MessageIdConflictError。
        若该 message_id 此前因附件校验失败处于 'awaiting_file' 队头屏障态，允许上游补传文件后
        重发该消息并原地升级为 'queued'（即使修正文件后附件 file_id sha256 发生变化也放行）。
        available_at_ms 是重排窗口到期时间：窗口内晚到的更早消息仍会被先消费。
        """
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                f'SELECT batch_id, immutable_sha256, status FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                (message_id,),
            )
            row = cur.fetchone()
            if row is not None:
                if row['batch_id'] == 'legacy-sync':
                    raise StorageConflictError('INGRESS_RECHECK')
                if row['status'] == 'awaiting_file':
                    if sync_key and row['immutable_sha256'] != barrier_digest:
                        raise StorageConflictError('INGRESS_RECHECK')
                    self._check_ingress_alias(cur, message_id, sync_key)
                    cur.execute(
                        "UPDATE hx_qidian_messages SET source_id=?, domain=?, session_id=?, immutable_sha256=?, "
                        "occurred_at_ms=?, source_sequence=?, dispatch_json=?, status='queued', attempts=0, quota_attempts=0, "
                        "available_at_ms=?, lease_id=NULL, last_error=NULL, required_files_json=NULL, updated_at=? "
                        "WHERE message_id=?",
                        (
                            source_id,
                            domain,
                            session_id,
                            immutable_sha256,
                            int(occurred_at_ms),
                            int(source_sequence),
                            _json_dumps(dispatch_payload),
                            int(available_at_ms),
                            now_s,
                            message_id,
                        ),
                    )
                    return 'queued'
                if row['immutable_sha256'] != immutable_sha256:
                    raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                return 'duplicate'
            m_sql = self._driver.upsert_sql(
                'hx_qidian_messages',
                [
                    'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                    'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                    'status', 'attempts', 'available_at_ms', 'required_files_json', 'created_at', 'updated_at',
                ],
                ['message_id'],
                ['status', 'updated_at'],
            )
            cur.execute(
                m_sql,
                (
                    message_id,
                    source_id,
                    hashlib.sha256(message_id.encode('utf-8')).hexdigest()[:32],
                    domain,
                    session_id,
                    immutable_sha256,
                    int(occurred_at_ms),
                    int(source_sequence),
                    _json_dumps(dispatch_payload),
                    'queued',
                    0,
                    int(available_at_ms),
                    None,
                    now_s,
                    now_s,
                ),
            )
            self._check_ingress_alias(cur, message_id, sync_key)
        return 'queued'

    def record_im_file_barrier(
        self,
        *,
        source_id: str,
        message_id: str,
        domain: str,
        session_id: str,
        immutable_sha256: str,
        occurred_at_ms: int,
        source_sequence: int,
        required_file_ids: list[str],
        reason: str,
        dispatch_payload: dict | None = None,
        sync_key: str | None = None,
        barrier_digest: str | None = None,
        repair: dict | None = None,
    ) -> str:
        """当消息引用的附件缺失或校验失败时，写入会话严格保序队头屏障 (status='awaiting_file')。

        - 入站原子退回时 dispatch_payload=None（消息本体不入队、msg_parser 绝不执行）；
        - 同一会话任何后序消息（occurred_at_ms/source_sequence 在该屏障之后）在队列中严格等待；
        - 待上游重新上传文件并校验通过、重发本消息后，原地升级为 queued 并严格按顺序消费。
        """
        now_s = utc_now_iso()
        lock_sfx = self._driver.for_update_suffix()
        req_json = _json_dumps([str(x) for x in required_file_ids if x])
        if repair and dispatch_payload is None:
            # 入站缺件只存校验信息。消费时缺件的自动释放仍使用原本的文件编号列表。
            req_json = _json_dumps({'files': required_file_ids, 'repair': repair})
        disp_json = _json_dumps(dispatch_payload) if dispatch_payload is not None else None
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                f'SELECT batch_id, immutable_sha256, status FROM hx_qidian_messages WHERE message_id=?{lock_sfx}',
                (message_id,),
            )
            row = cur.fetchone()
            if row is not None:
                if row['batch_id'] == 'legacy-sync':
                    raise StorageConflictError('INGRESS_RECHECK')
                if row['status'] != 'awaiting_file':
                    if row['immutable_sha256'] != immutable_sha256:
                        raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                    return 'duplicate'
                if sync_key and row['immutable_sha256'] != barrier_digest:
                    raise StorageConflictError('INGRESS_RECHECK')
                self._check_ingress_alias(cur, message_id, sync_key)
                cur.execute(
                    "UPDATE hx_qidian_messages SET source_id=?, domain=?, session_id=?, immutable_sha256=?, "
                    "occurred_at_ms=?, source_sequence=?, dispatch_json=?, status='awaiting_file', "
                    "lease_id=NULL, last_error=?, required_files_json=?, updated_at=? WHERE message_id=?",
                    (
                        source_id,
                        domain,
                        session_id,
                        immutable_sha256,
                        int(occurred_at_ms),
                        int(source_sequence),
                        disp_json,
                        str(reason or 'ATTACHMENT_FILE_VERIFY_FAILED')[:250],
                        req_json,
                        now_s,
                        message_id,
                    ),
                )
                return 'awaiting_file'
            m_sql = self._driver.upsert_sql(
                'hx_qidian_messages',
                [
                    'message_id', 'source_id', 'batch_id', 'domain', 'session_id',
                    'immutable_sha256', 'occurred_at_ms', 'source_sequence', 'dispatch_json',
                    'status', 'attempts', 'available_at_ms', 'last_error', 'required_files_json',
                    'created_at', 'updated_at',
                ],
                ['message_id'],
                ['status', 'last_error', 'required_files_json', 'updated_at'],
            )
            cur.execute(
                m_sql,
                (
                    message_id,
                    source_id,
                    hashlib.sha256(message_id.encode('utf-8')).hexdigest()[:32],
                    domain,
                    session_id,
                    immutable_sha256,
                    int(occurred_at_ms),
                    int(source_sequence),
                    disp_json,
                    'awaiting_file',
                    0,
                    0,
                    str(reason or 'ATTACHMENT_FILE_VERIFY_FAILED')[:250],
                    req_json,
                    now_s,
                    now_s,
                ),
            )
            self._check_ingress_alias(cur, message_id, sync_key)
        return 'awaiting_file'

    def transition_claimed_to_awaiting_file(
        self,
        claim: dict,
        *,
        required_file_ids: list[str],
        reason: str,
    ) -> None:
        """异步消费阶段若发现磁盘附件被截断或校验失败，将已入队消息退回 awaiting_file 屏障态并阻塞同会话后续消息。"""
        now_s = utc_now_iso()
        req_json = _json_dumps([str(x) for x in required_file_ids if x])
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "UPDATE hx_qidian_messages SET status='awaiting_file', lease_id=NULL, "
                "last_error=?, required_files_json=?, updated_at=? WHERE message_id=? "
                "AND status='queued' AND lease_id=?",
                (str(reason or 'ATTACHMENT_FILE_VERIFY_FAILED')[:250], req_json, now_s, claim['message_id'],
                 claim['lease_id']),
            )

    def release_im_messages_awaiting_file(self, file_id: str, verify_fn) -> int:
        """文件补传并校验通过后，自动释放已持有完整 dispatch_json 且所有依赖文件均已就绪的 awaiting_file 消息。"""
        if not file_id:
            return 0
        now_s = utc_now_iso()
        now_ms = epoch_ms_now()
        # P0-10: 严禁在 DB 写事务内调用磁盘 verify_fn（锁顺序反转/长事务）。
        # 分为：1) 短只读查询候选集 -> 2) 事务外磁盘校验 -> 3) 短写事务 CAS 更新。
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                "SELECT message_id, required_files_json FROM hx_qidian_messages "
                "WHERE status='awaiting_file' AND dispatch_json IS NOT NULL "
                "ORDER BY occurred_at_ms ASC LIMIT 200",
            )
            rows = cur.fetchall()
        ready_mids: list[str] = []
        for r in rows:
            req_ids = _json_loads(r.get('required_files_json'), [])
            if not isinstance(req_ids, list) or file_id not in req_ids:
                continue
            if all(bool((verify_fn(fid) or {}).get('ok')) for fid in req_ids):
                ready_mids.append(r['message_id'])
        if not ready_mids:
            return 0
        released = 0
        with self._driver.transaction(write=True) as cur:
            for mid_r in ready_mids:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='queued', available_at_ms=?, "
                    "lease_id=NULL, last_error=NULL, required_files_json=NULL, updated_at=? "
                    "WHERE message_id=? AND status='awaiting_file'",
                    (now_ms, now_s, mid_r),
                )
                if cur.rowcount:
                    released += int(cur.rowcount)
        return released

    def record_file(self, meta: dict) -> bool:
        """登记转存文件元数据。已存在（同 sha256）返回 False，保留首次登记的文件名。"""
        now_s = utc_now_iso()
        with self._driver.transaction(write=True) as cur:
            cur.execute('SELECT file_id FROM hx_files WHERE file_id=?', (meta['file_id'],))
            if cur.fetchone() is not None:
                return False
            sql = self._driver.upsert_sql(
                'hx_files',
                ['file_id', 'sha256', 'size_bytes', 'mime', 'file_type', 'file_name', 'storage_path', 'self_id', 'message_id', 'created_at', 'updated_at'],
                ['file_id'],
                ['updated_at'],
            )
            cur.execute(
                sql,
                (
                    meta['file_id'], meta['sha256'], int(meta.get('size') or 0), str(meta.get('mime') or '')[:128],
                    str(meta.get('type') or 'file')[:16], str(meta.get('name') or '')[:255], str(meta.get('storage_path') or '')[:512],
                    str(meta.get('self_id') or '')[:128], str(meta.get('message_id') or '')[:191], now_s, now_s,
                ),
            )
        return True

    def delete_file(self, file_id: str) -> bool:
        """原子退回/清除损坏文件时同步移除 hx_files 元数据记录。"""
        with self._driver.transaction(write=True) as cur:
            cur.execute('DELETE FROM hx_files WHERE file_id=?', (file_id,))
            return bool(cur.rowcount)

    def get_file(self, file_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_files WHERE file_id=?', (file_id,))
            row = cur.fetchone()
        return dict(row) if row else None

    @staticmethod
    def _exclude_sessions(keys: tuple[str, ...]) -> tuple[str, list[str]]:
        excluded = []
        params = []
        for key in keys:
            domain, sep, sid = key.partition('::')
            if sep:
                excluded.append('AND NOT (q.domain=? AND q.session_id=?)')
                params.extend((domain, sid))
        return ' '.join(excluded), params

    def lookup_im_domain(self, session_id: str, order: tuple[int, int], reply_id: str | None = None) -> str | None:
        """被引消息按本会话内的完整标识查找，无引用时只用未消费消息补充会话路由。"""
        with self._driver.transaction(write=False) as cur:
            if reply_id:
                cur.execute(
                    "SELECT q.domain FROM hx_qidian_messages q WHERE q.message_id=? AND q.session_id=? "
                    "AND (q.status IN ('queued','awaiting_file') OR (q.status='processed' AND EXISTS ("
                    "SELECT 1 FROM hx_sessions s JOIN hx_messages m ON m.domain=s.domain "
                    "AND m.session_id=s.session_id AND m.session_epoch=s.session_epoch "
                    "WHERE s.domain=q.domain AND s.session_id=q.session_id AND m.message_id=q.message_id)))",
                    (reply_id, session_id),
                )
                row = cur.fetchone()
                if row:
                    return row['domain']
            cur.execute(
                "SELECT domain FROM hx_qidian_messages WHERE session_id=? AND domain IN ('spot_bond','money_market') "
                "AND status IN ('queued','awaiting_file') AND (occurred_at_ms,source_sequence)<(?,?) "
                "ORDER BY occurred_at_ms DESC, source_sequence DESC, created_at DESC, message_id DESC LIMIT 1",
                (session_id, *order),
            )
            return (cur.fetchone() or {}).get('domain')

    def claim_next_queued_qidian_message(
        self,
        *,
        exclude_session_keys: tuple[str, ...] = (),
        lease_ms: int = 120000,
    ) -> dict | None:
        """从异步队列认领一条待解析消息：跨会话并行，同会话严格按 (occurred_at_ms, source_sequence) 队头串行！"""
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_skip_locked_suffix()
        excluded, params = self._exclude_sessions(exclude_session_keys)
        with self._driver.transaction(write=True) as cur:
            # 先筛选真正可领取的会话队头，再取一条。后续消息数量不应影响别的会话。
            cur.execute(
                "SELECT q.* FROM hx_qidian_messages q WHERE q.status='queued' AND q.available_at_ms<=? "
                "AND NOT EXISTS (SELECT 1 FROM hx_qidian_messages p "
                "WHERE p.domain=q.domain AND p.session_id=q.session_id AND p.message_id<>q.message_id "
                "AND p.status IN ('queued','awaiting_file') AND ("
                "(p.lease_id IS NOT NULL AND p.available_at_ms>?) OR "
                "(p.occurred_at_ms, p.source_sequence, p.created_at, p.message_id) < "
                "(q.occurred_at_ms, q.source_sequence, q.created_at, q.message_id))) "
                f"{excluded} ORDER BY q.occurred_at_ms, q.source_sequence, q.created_at, q.message_id LIMIT 1{lock_sfx}",
                (now_ms, now_ms, *params),
            )
            chosen = cur.fetchone()
            if chosen is None:
                return None
            lease = uuid.uuid4().hex
            cur.execute(
                'UPDATE hx_qidian_messages SET lease_id=?, attempts=attempts+1, available_at_ms=?, updated_at=? '
                'WHERE message_id=?',
                (lease, epoch_ms_now() + max(5000, int(lease_ms)), utc_now_iso(), chosen['message_id']),
            )
            cur.execute('SELECT session_epoch, total_turns FROM hx_sessions WHERE domain=? AND session_id=?',
                        (chosen['domain'], chosen['session_id']))
            head = cur.fetchone() or {}
            return {
                'message_id': chosen['message_id'],
                'source_id': chosen['source_id'],
                'batch_id': chosen['batch_id'],
                'domain': chosen['domain'],
                'session_id': chosen['session_id'],
                'lease_id': lease,
                'session_head': (head.get('session_epoch') or '', int(head.get('total_turns') or 0)),
                'attempts': int(chosen['attempts'] or 0) + 1,
                'dispatch_payload': self._rehydrate_queued_images(cur, chosen, _json_loads(chosen['dispatch_json'], {})),
            }

    def renew_queued_qidian_message(self, claim: dict, *, lease_ms: int) -> bool:
        """只给仍在队列中且持有同一租约的任务续期，不增加尝试次数。"""
        with self._driver.transaction(write=True) as cur:
            # 等待行锁的时间可能跨过截止时间。取得锁后重新取时，且不能接管新持有者。
            cur.execute(
                "SELECT available_at_ms FROM hx_qidian_messages WHERE message_id=? AND source_id=? AND batch_id=? "
                "AND status='queued' AND lease_id=?" + self._driver.for_update_suffix(),
                (claim['message_id'], claim['source_id'], claim['batch_id'], claim['lease_id']),
            )
            owned = cur.fetchone()
            now = epoch_ms_now()
            if not owned or owned['available_at_ms'] <= now:
                return False
            cur.execute(
                "UPDATE hx_qidian_messages SET available_at_ms=?, updated_at=? "
                "WHERE message_id=? AND source_id=? AND batch_id=? AND status='queued' "
                "AND lease_id=? AND available_at_ms>?",
                (now + max(5000, int(lease_ms)), utc_now_iso(), claim['message_id'], claim['source_id'],
                 claim['batch_id'], claim['lease_id'], now),
            )
            return cur.rowcount == 1

    def finish_queued_qidian_message(
        self,
        claim: dict,
        *,
        error: str | None = None,
        max_attempts: int = 6,
        retry_base_ms: int = 1000,
        quota_pause_ms: int | None = None,
        cursor=None,
    ) -> bool:
        mid = claim['message_id']
        src = claim['source_id']
        bid = claim['batch_id']
        with (nullcontext(cursor) if cursor is not None else self._driver.transaction(write=True)) as cur:
            # 截止时间决定何时可以重领。提交时在行锁内校验实际持有者，
            # 长耗时任务若没有被接管，仍可登记成功或失败，防止整条会话无限重跑。
            cur.execute(
                "SELECT attempts, quota_attempts FROM hx_qidian_messages WHERE message_id=? AND source_id=? AND batch_id=? "
                "AND status='queued' AND lease_id=?" + self._driver.for_update_suffix(),
                (mid, src, bid, claim['lease_id']),
            )
            owned = cur.fetchone()
            if owned is None:
                return False
            now_s = utc_now_iso()
            now_ms = epoch_ms_now()
            if quota_pause_ms is not None:
                # attempts 保留领取总数，额度拒绝单独记账并保留原投递内容。
                # 额度等待按配置落库，不使用普通错误的指数退避及一分钟上限。
                if not error or quota_pause_ms <= 0:
                    raise ValueError('QUEUE_QUOTA_PAUSE_INVALID')
                cur.execute(
                    "UPDATE hx_qidian_messages SET lease_id=NULL, quota_attempts=quota_attempts+1, "
                    "last_error=?, available_at_ms=?, updated_at=? "
                    "WHERE message_id=? AND status='queued' AND lease_id=? AND attempts>quota_attempts",
                    (error[:250], now_ms + quota_pause_ms, now_s, mid, claim['lease_id']),
                )
                return cur.rowcount == 1
            ordinary_attempt = max(1, int(owned['attempts']) - int(owned['quota_attempts']))
            if error is None:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='processed', lease_id=NULL, last_error=NULL, dispatch_json=NULL, updated_at=? "
                    "WHERE message_id=?",
                    (now_s, mid),
                )
                if claim.get('domain') and claim.get('session_id'):
                    cur.execute(
                        "UPDATE hx_message_images SET image_bytes=NULL, storage='none', updated_at=? "
                        "WHERE domain=? AND session_id=? AND message_id=? AND role='body'",
                        (now_s, claim['domain'], claim['session_id'], mid),
                    )
            elif ordinary_attempt >= max_attempts:
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='failed', lease_id=NULL, last_error=?, updated_at=? WHERE message_id=?",
                    (error[:250], now_s, mid),
                )
            else:
                delay_ms = min(60000, retry_base_ms * (2 ** (ordinary_attempt - 1)))
                cur.execute(
                    "UPDATE hx_qidian_messages SET status='queued', lease_id=NULL, last_error=?, available_at_ms=?, updated_at=? "
                    "WHERE message_id=?",
                    (error[:250], now_ms + delay_ms, now_s, mid),
                )
                return True

            cur.execute(
                "SELECT COUNT(*) AS rem FROM hx_qidian_messages WHERE source_id=? AND batch_id=? AND status IN ('queued','awaiting_file')",
                (src, bid),
            )
            rem = int((cur.fetchone() or {}).get('rem') or 0)
            if rem == 0:
                cur.execute(
                    "SELECT COUNT(*) AS fail_cnt FROM hx_qidian_messages WHERE source_id=? AND batch_id=? AND status='failed'",
                    (src, bid),
                )
                fail_cnt = int((cur.fetchone() or {}).get('fail_cnt') or 0)
                cur.execute(
                    'UPDATE hx_qidian_batches SET status=?, last_error=?, updated_at=? WHERE source_id=? AND batch_id=?',
                    ('partial_failed' if fail_cnt else 'processed', error[:250] if fail_cnt and error else None, now_s, src, bid),
                )
            return True

    def set_collector_source_domain(self, source_id: str, default_domain: str | None) -> dict:
        now_s = utc_now_iso()
        sql = self._driver.upsert_sql(
            'hx_collector_sources',
            ['source_id', 'default_domain', 'updated_at'],
            ['source_id'],
            ['default_domain', 'updated_at'],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, (source_id, default_domain, now_s))
        return {'source_id': source_id, 'default_domain': default_domain, 'updated_at': now_s}

    def get_collector_source_domain(self, source_id: str) -> str | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT default_domain FROM hx_collector_sources WHERE source_id=?', (source_id,))
            row = cur.fetchone()
            return (row or {}).get('default_domain') or None

    def list_collector_sources(self) -> list[dict]:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_collector_sources ORDER BY updated_at DESC')
            rows = cur.fetchall()
        return [
            {
                'source_id': r['source_id'],
                'default_domain': r['default_domain'],
                'account_id': r['account_id'],
                'client_running': None if r['client_running'] is None else bool(r['client_running']),
                'logged_in': None if r['logged_in'] is None else bool(r['logged_in']),
                'online': None if r['online'] is None else bool(r['online']),
                'capture_status': r['capture_status'],
                'observed_at': r['observed_at'],
                'status': _json_loads(r['status_json'], {}),
                'updated_at': r['updated_at'],
            }
            for r in rows
        ]

    # ------------------------------------------------------------------
    # 5. 下游事务级 Outbox 持久化、退避重试、会话队头保序与死信重推
    # ------------------------------------------------------------------
    def _format_outbox_row(self, r: dict) -> dict:
        target = r['target_url'] or '(未配置外部URL，已生成标准报文记入数据库 Outbox 审计表)'
        return {
            'delivery_id': r['delivery_id'],
            'route': r['route'],
            'route_cn': r['route_cn'] or r['route'],
            'domain': r['domain'],
            'session_id': r['session_id'],
            'session_epoch': r['session_epoch'] or '',
            'turn_no': int(r['turn_no'] or 0),
            'message_id': r['message_id'],
            'target_url': target,
            'status': r['status'],
            'http_status': r['http_status'],
            'attempts': int(r['attempts'] or 0),
            'max_attempts': int(r['max_attempts'] or 8),
            'error': r['last_error'],
            'elapsed_ms': float(r['elapsed_ms'] or 0.0),
            'pushed_at': r['pushed_at'],
            'delivered_at': r['delivered_at'],
            'payload': _json_loads(r['payload_json'], {}),
            'ack': _json_loads(r['ack_json'], None),
        }

    def save_outbox_record(self, rec: dict, *, next_retry_at_ms: int = 0, max_attempts: int = 8) -> bool:
        now_s = utc_now_iso()
        raw_url = rec.get('raw_target_url') if 'raw_target_url' in rec else rec.get('target_url') or ''
        if raw_url.startswith('(未配置'):
            raw_url = ''
        delivered_at = now_s if rec.get('status') == 'delivered' else None
        sql = self._driver.upsert_sql(
            'hx_downstream_outbox',
            [
                'delivery_id', 'route', 'route_cn', 'domain', 'session_id', 'session_epoch',
                'turn_no', 'message_id', 'target_url', 'payload_json', 'status', 'http_status',
                'attempts', 'max_attempts', 'next_retry_at_ms', 'lease_id', 'last_error',
                'ack_json', 'elapsed_ms', 'pushed_at', 'delivered_at', 'created_at', 'updated_at',
            ],
            ['delivery_id'],
            [
                'target_url', 'status', 'http_status', 'attempts', 'max_attempts',
                'next_retry_at_ms', 'lease_id', 'last_error', 'ack_json',
                'elapsed_ms', 'pushed_at', 'delivered_at', 'updated_at',
            ],
        )
        with self._driver.transaction(write=True) as cur:
            if rec.get('lease_id'):
                cur.execute(
                    "SELECT delivery_id FROM hx_downstream_outbox WHERE delivery_id=? AND lease_id=? "
                    "AND status IN ('pending','retry_pending')" + self._driver.for_update_suffix(),
                    (rec['delivery_id'], rec['lease_id']),
                )
                if cur.fetchone() is None:
                    return False
            cur.execute(
                sql,
                (
                    rec['delivery_id'],
                    rec['route'],
                    rec.get('route_cn') or rec['route'],
                    rec['domain'],
                    rec['session_id'],
                    rec.get('session_epoch') or '',
                    int(rec.get('turn_no') or 0),
                    rec['message_id'],
                    raw_url,
                    _json_dumps(rec['payload']),
                    rec['status'],
                    rec.get('http_status'),
                    int(rec.get('attempts') or 0),
                    int(max_attempts),
                    int(next_retry_at_ms),
                    None,
                    (str(rec['error'])[:250] if rec.get('error') else None),
                    _json_dumps(rec['ack']) if rec.get('ack') is not None else None,
                    float(rec.get('elapsed_ms') or 0.0),
                    rec.get('pushed_at') or now_s,
                    delivered_at,
                    now_s,
                    now_s,
                ),
            )
            return True

    def claim_due_outbox_delivery(
        self,
        *,
        exclude_session_keys: tuple[str, ...] = (),
        lease_ms: int = 30000,
        delivery_id: str | None = None,
    ) -> dict | None:
        """前台首投与后台重试共用同一租约，先排除受阻会话，再领取到期记录。"""
        now_ms = epoch_ms_now()
        lock_sfx = self._driver.for_update_skip_locked_suffix()
        excluded, params = self._exclude_sessions(exclude_session_keys)
        if delivery_id is not None:
            excluded += ' AND q.delivery_id=?'
            params.append(delivery_id)
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "SELECT q.* FROM hx_downstream_outbox q WHERE q.status IN ('pending', 'retry_pending') "
                "AND q.next_retry_at_ms<=? AND NOT EXISTS (SELECT 1 FROM hx_downstream_outbox p "
                "WHERE p.domain=q.domain AND p.session_id=q.session_id AND p.session_epoch=q.session_epoch "
                "AND p.status IN ('pending', 'retry_pending') AND p.turn_no<q.turn_no) "
                f"{excluded} ORDER BY q.next_retry_at_ms, q.turn_no, q.delivery_id LIMIT 1{lock_sfx}",
                (now_ms, *params),
            )
            chosen = cur.fetchone()
            if chosen is None:
                return None
            lease = uuid.uuid4().hex
            cur.execute(
                'UPDATE hx_downstream_outbox SET lease_id=?, next_retry_at_ms=?, updated_at=? WHERE delivery_id=?',
                (lease, now_ms + max(5000, int(lease_ms)), utc_now_iso(), chosen['delivery_id']),
            )
            out = self._format_outbox_row(chosen)
            out['raw_target_url'] = chosen['target_url'] or ''
            out['lease_id'] = lease
            return out

    def get_outbox_delivery(self, delivery_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_downstream_outbox WHERE delivery_id=?', (delivery_id,))
            row = cur.fetchone()
            if row is None:
                return None
            out = self._format_outbox_row(row)
            out['raw_target_url'] = row['target_url'] or ''
            return out

    def mark_outbox_for_manual_retry(
        self, delivery_id: str, *, override_url: str | None = None, lease_ms: int = 30000,
    ) -> dict | None:
        now_ms = epoch_ms_now()
        lease = uuid.uuid4().hex
        with self._driver.transaction(write=True) as cur:
            cur.execute('SELECT * FROM hx_downstream_outbox WHERE delivery_id=?' + self._driver.for_update_suffix(),
                        (delivery_id,))
            row = cur.fetchone()
            if row is None or (row['lease_id'] and row['next_retry_at_ms'] > now_ms):
                return None
            new_url = override_url if override_url is not None else (row['target_url'] or '')
            cur.execute(
                "UPDATE hx_downstream_outbox SET status='retry_pending', target_url=?, next_retry_at_ms=?, "
                "lease_id=?, updated_at=? WHERE delivery_id=?",
                (new_url, now_ms + max(5000, int(lease_ms)), lease, utc_now_iso(), delivery_id),
            )
            out = self._format_outbox_row(row)
            out.update(status='retry_pending', raw_target_url=new_url, lease_id=lease)
            return out

    def list_outbox_deliveries(
        self,
        *,
        route: str | None = None,
        session_id: str | None = None,
        domain: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if route:
            clauses.append('route=?')
            args.append(route)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if status:
            clauses.append('status=?')
            args.append(status)
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                f'SELECT * FROM hx_downstream_outbox{where_sql} ORDER BY updated_at DESC, turn_no DESC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        return [self._format_outbox_row(r) for r in rows]

    def outbox_counts_snapshot(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        total = 0
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT route, status, COUNT(*) AS cnt FROM hx_downstream_outbox GROUP BY route, status')
            for r in cur.fetchall():
                c = int(r['cnt'] or 0)
                counts[f"{r['route']}:{r['status']}"] = c
                total += c
        counts['total'] = total
        return counts

    # ------------------------------------------------------------------
    # 5b. 零篡改 MQ 消息队列与暂存 Outbox 表 (hx_mq_outbox：payload_json 与 payload_sha256 永不二次覆写)
    # ------------------------------------------------------------------
    @staticmethod
    def _format_mq_outbox_row(row: dict) -> dict:
        mq_id = str(row.get('mq_message_id') or row.get('event_id') or '')
        ev_id = str(row.get('event_id') or mq_id)
        payload_json = str(row.get('payload_json') or '{}')
        payload_obj = _json_loads(payload_json, {})
        payload_sha = str(row.get('payload_sha256') or '') or hashlib.sha256(payload_json.encode('utf-8')).hexdigest()
        st_col = int(row.get('send_time_ms') or 0)
        if st_col <= 0 and isinstance(payload_obj, dict):
            raw_st = payload_obj.get('sendTime')
            if isinstance(raw_st, (int, float)) and not isinstance(raw_st, bool) and raw_st > 0:
                st_col = int(raw_st)
            elif isinstance(raw_st, str) and raw_st.strip():
                s_st = raw_st.strip()
                if s_st.isdigit():
                    st_col = int(s_st)
                else:
                    try:
                        st_col = int(datetime.fromisoformat(s_st.replace('Z', '+00:00')).timestamp() * 1000)
                    except ValueError:
                        pass
        fast_val = row.get('fast_path')
        return {
            'mq_message_id': mq_id,
            'event_id': ev_id,
            'topic': row['topic'],
            'route': row.get('route') or '',
            'parser_service': row.get('parser_service') or '',
            'domain': row['domain'],
            'session_id': row['session_id'],
            'session_epoch': row.get('session_epoch') or '',
            'turn_no': int(row.get('turn_no') or 0),
            'message_id': row['message_id'],
            'partition_key': row.get('partition_key') or '',
            'send_time_ms': st_col,
            'kafka_partition': int(row['kafka_partition']) if row.get('kafka_partition') is not None else None,
            'kafka_offset': int(row['kafka_offset']) if row.get('kafka_offset') is not None else None,
            'fast_path': True if fast_val is None else bool(int(fast_val) if isinstance(fast_val, (int, str)) and str(fast_val).isdigit() else fast_val),
            'has_deal': bool(int(row['has_deal']) if isinstance(row.get('has_deal'), str) and str(row['has_deal']).isdigit() else row.get('has_deal')),
            'has_risk_conflict': bool(int(row['has_risk_conflict']) if isinstance(row.get('has_risk_conflict'), str) and str(row['has_risk_conflict']).isdigit() else row.get('has_risk_conflict')),
            'payload_json': payload_json,
            'payload_sha256': payload_sha,
            'payload': payload_obj,
            'status': row['status'],
            'attempts': int(row.get('attempts') or 0),
            'max_attempts': int(row.get('max_attempts') or 8),
            'next_retry_at_ms': int(row.get('next_retry_at_ms') or 0),
            'last_error': row.get('last_error'),
            'created_at': row['created_at'],
            'published_at': row.get('published_at'),
            'updated_at': row['updated_at'],
            'lease_until_ms': int(row.get('lease_until_ms') or 0),
        }

    @staticmethod
    def _mq_outbox_param_tuple(rec: dict) -> tuple[list[str], tuple]:
        now_s = utc_now_iso()
        mq_id = str(rec.get('mq_message_id') or rec.get('event_id') or '').strip()[:96]
        if not mq_id:
            raise ValueError('MQ_MESSAGE_ID_OR_EVENT_ID_REQUIRED')
        ev_id = str(rec.get('event_id') or mq_id).strip()[:96]
        if 'payload_json' in rec and rec['payload_json'] is not None:
            raw_payload_json = str(rec['payload_json'])
        else:
            raw_payload_json = _json_dumps(rec.get('payload') or {})
        payload_sha = str(rec.get('payload_sha256') or '').strip() or hashlib.sha256(raw_payload_json.encode('utf-8')).hexdigest()
        cols = [
            'mq_message_id', 'event_id', 'topic', 'route', 'parser_service', 'domain',
            'session_id', 'session_epoch', 'turn_no', 'message_id', 'partition_key',
            'send_time_ms', 'kafka_partition', 'kafka_offset',
            'fast_path', 'has_deal', 'has_risk_conflict',
            'payload_json', 'payload_sha256', 'status', 'attempts', 'max_attempts',
            'next_retry_at_ms', 'last_error', 'created_at', 'published_at', 'updated_at',
            'lease_until_ms', 'claim_token',
        ]
        claim_tok = str(rec.get('claim_token') or '').strip()[:64] or None
        params = (
            mq_id,
            ev_id,
            str(rec.get('topic') or '')[:128],
            str(rec.get('route') or '')[:32],
            str(rec.get('parser_service') or '')[:32],
            str(rec.get('domain') or '')[:32],
            str(rec.get('session_id') or '')[:180],
            str(rec.get('session_epoch') or '')[:32],
            int(rec.get('turn_no') or 0),
            str(rec.get('message_id') or '')[:191],
            str(rec.get('partition_key') or '')[:191],
            int(rec.get('send_time_ms') or 0),
            rec.get('kafka_partition'),
            rec.get('kafka_offset'),
            1 if rec.get('fast_path', True) else 0,
            1 if rec.get('has_deal') else 0,
            1 if rec.get('has_risk_conflict') else 0,
            raw_payload_json,
            payload_sha[:64],
            str(rec.get('status') or 'staged')[:32],
            int(rec.get('attempts') or 0),
            int(rec.get('max_attempts') or 8),
            int(rec.get('next_retry_at_ms') or 0),
            (str(rec['last_error'])[:250] if rec.get('last_error') else None),
            str(rec.get('created_at') or now_s),
            rec.get('published_at'),
            str(rec.get('updated_at') or now_s),
            int(rec.get('lease_until_ms') or 0) if claim_tok else 0,
            claim_tok,
        )
        return cols, params

    def save_mq_outbox_record(self, rec: dict) -> None:
        """首次持久化 MQ 消息：同时支持 mq_message_id 与 event_id，若主键已存在仅更新投递状态元数据，严禁覆写 payload_json 与 payload_sha256。"""
        cols, params = self._mq_outbox_param_tuple(rec)
        sql = self._driver.upsert_sql(
            'hx_mq_outbox',
            cols,
            ['mq_message_id'],
            [
                'kafka_partition', 'kafka_offset', 'status', 'attempts', 'max_attempts',
                'next_retry_at_ms', 'last_error', 'published_at', 'updated_at',
                'lease_until_ms', 'claim_token',
            ],
        )
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, params)

    def insert_mq_outbox_record_if_absent(
        self,
        rec: dict,
        *,
        cursor=None,
        _prepared: tuple[list[str], tuple] | None = None,
    ) -> bool:
        """仅当 mq_message_id 尚不存在时插入（主线程先落库 pending + 租约）；已存在返回 False 且不改动任何列。

        用普通 INSERT + 捕获主键冲突实现，不依赖驱动 rowcount 语义（PyMySQL CLIENT.FOUND_ROWS 等）。
        """
        cols, params = _prepared if _prepared is not None else self._mq_outbox_param_tuple(rec)
        sql = f"INSERT INTO hx_mq_outbox ({', '.join(cols)}) VALUES ({', '.join(['?'] * len(cols))})"
        try:
            with (nullcontext(cursor) if cursor is not None else self._driver.transaction(write=True)) as cur:
                cur.execute(sql, params)
            return True
        except Exception as exc:  # noqa: BLE001
            if type(exc).__name__ == 'IntegrityError':
                code = exc.args[0] if exc.args else None
                msg = str(exc)
                if code == 1062 or 'UNIQUE constraint failed' in msg or 'Duplicate entry' in msg:
                    return False
            raise

    def update_mq_outbox_delivery_state(self, rec: dict) -> None:
        """更新 MQ 投递状态（SQL 语句物理层面不包含 payload_json / payload_sha256 列，100% 保证零篡改）。"""
        self.finish_mq_outbox_delivery(rec, claim_token=None)

    def mark_kafka_write_started(self, mq_message_id: str, claim_token: str) -> bool:
        """在调用非事务 Kafka 之前持久化不确定区间。进程失联时由人工核账，禁止按普通过期租约重投。"""
        if not mq_message_id or not claim_token:
            return False
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                "UPDATE hx_mq_outbox SET status='outcome_unknown',last_error=?,updated_at=? "
                "WHERE mq_message_id=? AND claim_token=? AND status IN ('pending','sending') "
                "AND lease_until_ms>? AND route<>'staging'",
                ('KAFKA_ACK_PENDING', utc_now_iso(), mq_message_id, claim_token, epoch_ms_now()),
            )
            return int(cur.rowcount or 0)==1

    def finish_mq_outbox_delivery(self, rec: dict, *, claim_token: str | None) -> bool:
        """发送结束后回写状态并释放租约。给出 claim_token 时为 CAS：仅当前持有该令牌的行才更新，返回是否更新成功。"""
        now_s = rec.get('updated_at') or utc_now_iso()
        mq_id = str(rec.get('mq_message_id') or rec.get('event_id') or '')
        sql = (
            'UPDATE hx_mq_outbox SET kafka_partition=?, kafka_offset=?, status=?, attempts=?, max_attempts=?, '
            'next_retry_at_ms=?, last_error=?, published_at=?, updated_at=?, lease_until_ms=0, claim_token=NULL '
            'WHERE mq_message_id=?'
        )
        params: list = [
            rec.get('kafka_partition'),
            rec.get('kafka_offset'),
            rec['status'],
            int(rec.get('attempts') or 0),
            int(rec.get('max_attempts') or 8),
            int(rec.get('next_retry_at_ms') or 0),
            (str(rec['last_error'])[:250] if rec.get('last_error') else None),
            rec.get('published_at'),
            now_s,
            mq_id,
        ]
        if claim_token:
            sql += ' AND claim_token=?'
            params.append(str(claim_token))
        with self._driver.transaction(write=True) as cur:
            cur.execute(sql, tuple(params))
            return int(cur.rowcount or 0) >= 1

    def get_mq_outbox_record(self, mq_message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? OR event_id=? LIMIT 1', (mq_message_id, mq_message_id))
            row = cur.fetchone()
            return self._format_mq_outbox_row(row) if row else None

    def find_repo_raw_message_outbox(self, session_id: str, message_id: str) -> dict | None:
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                "SELECT * FROM hx_mq_outbox WHERE domain='money_market' AND route='repo_raw_message' "
                "AND session_id=? AND message_id=? "
                "ORDER BY created_at DESC LIMIT 1",
                (str(session_id), str(message_id)),
            )
            row = cur.fetchone()
            return self._format_mq_outbox_row(row) if row else None

    # ---- MQ outbox 原子领取（CAS + 租约） -------------------------------------------------
    # 状态机：pending(主线程发送中，持租约) / sending(drain 或补投领取，持租约)
    #        --发送成功--> published ；--失败--> retry_pending / dead_letter（同时清空 claim_token、lease_until_ms=0）。
    # 只有 CAS `UPDATE ... WHERE <可领取条件>` rowcount==1 的一方才允许发 Kafka；
    # pending/sending 只有在租约过期后（进程崩溃、发送卡死）才能被别人接手。
    MQ_OUTBOX_DEFAULT_LEASE_MS = 60_000

    @staticmethod
    def _mq_claim_condition(*, force: bool, allow_unknown: bool = False) -> str:
        # 存量 pending 行（迁移前写入，lease_until_ms=0）按 updated_at 早于 now-lease 视为租约过期
        lease_expired = (
            "(status IN ('pending', 'sending') AND ("
            "(lease_until_ms > 0 AND lease_until_ms <= ?) OR (lease_until_ms = 0 AND updated_at < ?)))"
        )
        if force:
            ready = (
                "status IN ('retry_pending', 'staged', 'dead_letter', 'outcome_unknown')"
                if allow_unknown
                else "status IN ('retry_pending', 'staged', 'dead_letter')"
            )
            return f"route <> 'staging' AND ({ready} OR {lease_expired})"
        ready = "(status IN ('retry_pending', 'staged') AND next_retry_at_ms <= ?)"
        return f"route <> 'staging' AND ({ready} OR {lease_expired})"

    @staticmethod
    def _mq_claim_params(now_ms: int, lease_ms: int, *, force: bool) -> tuple:
        cutoff_iso = datetime.fromtimestamp(max(0, now_ms - lease_ms) / 1000.0, tz=timezone.utc).strftime(
            '%Y-%m-%dT%H:%M:%S.%f'
        )[:-3] + 'Z'
        if force:
            return (now_ms, cutoff_iso)
        return (now_ms, now_ms, cutoff_iso)

    def _mq_lease_ms(self, lease_ms: int | None) -> int:
        try:
            val = int(lease_ms) if lease_ms is not None else self.MQ_OUTBOX_DEFAULT_LEASE_MS
        except (TypeError, ValueError):
            val = self.MQ_OUTBOX_DEFAULT_LEASE_MS
        return max(1000, val)

    def _format_claimed_mq_outbox_row(self, row: dict, token: str) -> dict:
        """投递须核验库内原值。历史查询展示用的空载荷、摘要回填不能作为投递依据。"""
        try:
            result = self._format_mq_outbox_row(row)
        except (TypeError, ValueError, OverflowError):
            # 仅隔离本行格式转换错误。领取事务、查询和状态写回错误照常上抛。
            result = {**row, '_invalid_delivery_metadata': True}
        result['payload_json'] = row.get('payload_json')
        result['payload_sha256'] = row.get('payload_sha256')
        result['claim_token'] = token
        return result

    def claim_due_mq_outbox_records(
        self,
        *,
        limit: int = 100,
        lease_ms: int | None = None,
        claim_token: str | None = None,
    ) -> list[dict]:
        """原子领取到期待投递的 MQ outbox 行：逐行 CAS 改为 `sending` 并写租约，只返回本次 rowcount==1 领到的行。

        返回的每行带 `claim_token`，发送完成后必须用 `finish_mq_outbox_delivery(rec, claim_token=...)` 回写。
        MySQL 8.0.1+ 候选查询使用 `FOR UPDATE SKIP LOCKED`，多实例并发 drain 互不阻塞。
        """
        now_ms = epoch_ms_now()
        lease = self._mq_lease_ms(lease_ms)
        lim = max(1, min(int(limit), 500))
        token = str(claim_token or uuid.uuid4().hex)[:64]
        now_s = utc_now_iso()
        cond = self._mq_claim_condition(force=False)
        cond_params = self._mq_claim_params(now_ms, lease, force=False)
        lock_sfx = self._driver.for_update_skip_locked_suffix() if hasattr(self._driver, 'for_update_skip_locked_suffix') else ''
        claimed_ids: list[str] = []
        rows_out: list[dict] = []
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                f'SELECT mq_message_id FROM hx_mq_outbox WHERE {cond} '
                f"ORDER BY send_time_ms ASC, turn_no ASC, CASE WHEN route='repo_raw_message' THEN 0 ELSE 1 END, "
                f'created_at ASC LIMIT ?{lock_sfx}',
                (*cond_params, lim),
            )
            cand_ids = [str(r['mq_message_id']) for r in cur.fetchall()]
            for mid in cand_ids:
                cur.execute(
                    f"UPDATE hx_mq_outbox SET status='sending', claim_token=?, lease_until_ms=?, updated_at=? "
                    f'WHERE mq_message_id=? AND {cond}',
                    (token, now_ms + lease, now_s, mid, *cond_params),
                )
                if int(cur.rowcount or 0) == 1:
                    claimed_ids.append(mid)
            for mid in claimed_ids:
                cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? AND claim_token=?', (mid, token))
                row = cur.fetchone()
                if row is not None:
                    rows_out.append(row)
        return [self._format_claimed_mq_outbox_row(row, token) for row in rows_out]

    def claim_mq_outbox_record(
        self,
        mq_message_id: str,
        *,
        lease_ms: int | None = None,
        claim_token: str | None = None,
        force: bool = True,
        allow_unknown: bool = False,
    ) -> dict | None:
        """按编号原子领取一行（手工补投 / 同一 mq_message_id 再次入队）。

        `force=True` 时 retry_pending / staged / dead_letter 不看退避时间立即可领；pending/sending 仍须租约过期。
        `outcome_unknown` 仅在显式 `allow_unknown=True`（人工确认重投）时才允许领取。
        已 published 或正被他人持有租约时返回 None（调用方不得发送）。
        """
        now_ms = epoch_ms_now()
        lease = self._mq_lease_ms(lease_ms)
        token = str(claim_token or uuid.uuid4().hex)[:64]
        cond = self._mq_claim_condition(force=force, allow_unknown=allow_unknown)
        cond_params = self._mq_claim_params(now_ms, lease, force=force)
        with self._driver.transaction(write=True) as cur:
            cur.execute(
                'SELECT mq_message_id FROM hx_mq_outbox WHERE mq_message_id=? OR event_id=? LIMIT 1',
                (mq_message_id, mq_message_id),
            )
            hit = cur.fetchone()
            if hit is None:
                return None
            mid = str(hit['mq_message_id'])
            cur.execute(
                f"UPDATE hx_mq_outbox SET status='sending', claim_token=?, lease_until_ms=?, updated_at=? "
                f'WHERE mq_message_id=? AND {cond}',
                (token, now_ms + lease, utc_now_iso(), mid, *cond_params),
            )
            if int(cur.rowcount or 0) != 1:
                return None
            cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=? AND claim_token=?', (mid, token))
            row = cur.fetchone()
        if row is None:
            return None
        return self._format_claimed_mq_outbox_row(row, token)

    def list_mq_outbox_records(
        self,
        *,
        domain: str | None = None,
        topic: str | None = None,
        route: str | None = None,
        exclude_route: str | None = None,
        session_id: str | None = None,
        status: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> list[dict]:
        clauses: list[str] = []
        args: list = []
        if domain:
            clauses.append('domain=?')
            args.append(domain)
        if topic:
            clauses.append('topic=?')
            args.append(topic)
        if route:
            clauses.append('route=?')
            args.append(route)
        if exclude_route:
            clauses.append('route<>?')
            args.append(exclude_route)
        if session_id:
            clauses.append('session_id=?')
            args.append(session_id)
        if status:
            clauses.append('status=?')
            args.append(status)
        where_sql = (' WHERE ' + ' AND '.join(clauses)) if clauses else ''
        lim = max(1, min(int(limit), 500))
        off = max(0, int(offset))
        with self._driver.transaction(write=False) as cur:
            cur.execute(
                f'SELECT * FROM hx_mq_outbox{where_sql} ORDER BY send_time_ms ASC, turn_no ASC, created_at ASC LIMIT ? OFFSET ?',
                tuple([*args, lim, off]),
            )
            rows = cur.fetchall()
        return [self._format_mq_outbox_row(r) for r in rows]

    def mq_outbox_counts_snapshot(self) -> dict[str, int]:
        counts: dict[str, int] = {}
        total = 0
        with self._driver.transaction(write=False) as cur:
            cur.execute('SELECT topic, status, COUNT(*) AS cnt FROM hx_mq_outbox GROUP BY topic, status')
            for r in cur.fetchall():
                c = int(r['cnt'] or 0)
                counts[f"{r['topic']}:{r['status']}"] = c
                total += c
        counts['total'] = total
        return counts

    # ------------------------------------------------------------------
    # 6. 数据库整体健康与统计快照 (GET /v1/db/stats)
    # ------------------------------------------------------------------
    def stats_snapshot(self) -> dict:
        table_counts: dict[str, int] = {}
        with self._driver.transaction(write=False) as cur:
            for tbl in ALL_UNIFIED_TABLES:
                cur.execute(f'SELECT COUNT(*) AS cnt FROM {tbl}')
                table_counts[tbl] = int((cur.fetchone() or {}).get('cnt') or 0)
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_downstream_outbox GROUP BY status")
            outbox_by_status = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_mq_outbox GROUP BY status")
            mq_outbox_by_status = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
            cur.execute("SELECT status, COUNT(*) AS cnt FROM hx_qidian_messages GROUP BY status")
            qidian_queue = {r['status']: int(r['cnt'] or 0) for r in cur.fetchall()}
        out_stats = {
            'enabled': True,
            'dialect': self.dialect,
            'target': self.target_url,
            'tables': table_counts,
            'outbox_by_status': outbox_by_status,
            'mq_outbox_by_status': mq_outbox_by_status,
            'qidian_queue_by_status': qidian_queue,
        }
        if isinstance(self._driver, _MySQLDriver):
            out_stats['server_version'] = self._driver.server_version
            out_stats['server_vendor'] = self._driver.server_vendor
            out_stats['odku_mode'] = 'row_alias_8019' if self._driver._use_row_alias else 'values_legacy_compat'
        return out_stats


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
