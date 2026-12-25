"""持久化基础异常、路径解析、不可变摘要、图片元数据与复核标签工具。"""
from __future__ import annotations

import base64
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys
import time

ROOT = Path(__file__).resolve().parents[2]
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

