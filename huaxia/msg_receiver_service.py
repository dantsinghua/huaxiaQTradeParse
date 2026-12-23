#!/usr/bin/env python3
"""华夏理财（现券 + 资金）独立纯后端消息接收、会话级实时 Dify/DSL 解析与现券三路下游推送服务 (msg_receiver)。

核心职责（行内纯后端生产版）：
1. 接收现券（spot_bond）与资金（money_market）实时对话消息与同会话批量顺序消息流。
2. 严格执行「跨会话并行（a1-b1 ∥ a1-b2 ∥ a1-b3）、同一会话内逐消息严格串行（m1 -> m2 -> m3）」并发控制。
3. 支持按场景灵活独立配置 Dify 工作流（通过 `.env` 或 `/v1/workflows/config`）：
   - `dify`：实时请求行内已发布的 Dify 1.18 工作流 HTTP API（`/v1/workflows/run`），现券与资金可配置不同 Dify 实例与不同 API Key；
   - `dsl`（或 `auto` 未配置对应 Dify API Key 时）：纯标准库实时加载并编译执行 Dify 1.18 YAML DSL 文件
     （默认现券 `dify/huaxia-spot-bond-context.yml`、资金 `dify/huaxia-context.yml`）中的 Python3 工作流节点，零预置 Mock 数据。
4. 【仅现券场景 (spot_bond)】解析结果实时分流推送至对方 3 个独立下游接口（资金场景不触发此三路接口）：
   - ① 询价接口（`DOWNSTREAM_INQUIRY_URL`）：实时推送现券对话阶段新建询价、模糊询盘、对峙报价、改价改量与拍板意向；
   - ② 成交接口（`DOWNSTREAM_DEAL_URL`）：识别 `done` 与正式成交回执单，推送含「剩余期限、是否行权、我方交易方向、对手方、清算时间」五要素的成交报文；
   - ③ 批量报价接口（`DOWNSTREAM_BATCH_QUOTE_URL`）：识别单条或批量格式化私域行情（1~50+ 条），批量推送结构化双边盘口清单。
"""
from __future__ import annotations

import argparse
import base64
from collections import Counter, OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
import copy
from contextlib import ExitStack, contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import http.client
import http.server
import inspect
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import signal
import socketserver
import ssl
import stat
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import weakref

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
_VENDOR_DIR = ROOT / 'vendor'
if _VENDOR_DIR.is_dir() and str(_VENDOR_DIR) not in sys.path:
    sys.path.insert(0, str(_VENDOR_DIR))

from huaxia.bond_identity import bond_code_parts, bond_risk_text, bound_bond_entity
from huaxia.bond_parser import BondPipeline, format_epoch_ms
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.extractors import parse_message_datetime
from huaxia.bond_parser.quebee import build_quebee_mq_messages, enrich_spot_result_with_quebee_fields
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyContextClient, is_dify_quota_exhausted, workflow_used_model
from huaxia.workflow_wire import (
    load_workflow_side_output,
    loads_workflow_field,
    loads_workflow_object,
    restore_message_analysis_side,
    restore_workflow_object,
    restore_workflow_side_outputs,
    workflow_state_input,
)
from huaxia.context_engine import _instant, _scope_date, validate_deal_condition_rule
from huaxia.conversation_storage import (
    clean_money_state, money_turn_input, money_write_day, rejected_reference, repo_parser_state,
)
from huaxia.corpus_io import (
    build_preset_catalog,
    build_presets,
    build_template_csv_bytes,
    build_template_xlsx_bytes,
    decode_uploaded_messages,
    parse_four_column_text,
    read_es_sample_bytes,
)
from huaxia.identity import (
    DEFAULT_OWN_IDENTITY_PROFILE,
    build_identity_profile_from_env,
    extract_identity_profile,
    has_explicit_own_institution_evidence,
    normalize_identity_profile,
    resolve_sender_party,
)
from huaxia.im_protocol import (
    ImEventError, build_dispatch_payload, build_repo_raw_event, event_digest, legacy_event, legacy_scope,
    normalize_event, parse_time_ms, repair_digest,
)
from huaxia.media_store import FileUploadError, MediaStore, parse_upload
from huaxia.parser_images import available_images
from huaxia.tester_jobs import ParseStoreUnavailable, SessionBusy, TesterJobs
from huaxia.tester_live_runtime import LiveChannel, check_scope, exclusive_directory, make_channel, tester_paths, tester_settings

_PUBLIC_PATHS = frozenset({'/v1/messages', '/v1/files'})
# 上游（DMZ nginx）传入的 X-Request-ID 只接受安全字符，否则由本服务生成，避免日志注入
_REQUEST_ID_RE = re.compile(r'[A-Za-z0-9._:-]{1,128}')


def public_routes_only() -> bool:
    """对外只留上传消息（单条 IM 消息事件）、上传文件（对话附件转存）。MSG_RECEIVER_PUBLIC_ONLY=0 时恢复内部运维/测试台路由。"""
    raw = os.environ.get('MSG_RECEIVER_PUBLIC_ONLY', '1').strip().lower()
    return raw not in ('0', 'false', 'no', 'off')


def spot_vision_setting() -> str:
    """现券视觉开关（SPOT_VISION）：on / off / auto，缺省 auto。"""
    raw = (os.environ.get('SPOT_VISION') or 'auto').strip().lower()
    return raw if raw in ('on', 'off', 'auto') else 'auto'


def _env_int(name: str, default: int, lo: int, hi: int) -> int:
    try:
        val = int(str(os.environ.get(name) or default).strip())
    except ValueError:
        return default
    return max(lo, min(hi, val))


def _parse_bool_flag(raw, default: bool = True) -> bool:
    if raw is None:
        return default
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    s = str(raw).strip().lower()
    if not s:
        return default
    if s in ('1', 'true', 'yes', 'on', 'enabled'):
        return True
    if s in ('0', 'false', 'no', 'off', 'disabled'):
        return False
    return default


class ImAttachmentRollbackError(ValueError):
    """附件缺失或完整性校验失败时触发文件+消息原子退回（HTTP 424），msg_parser 不动作，同会话严格队头保序等待。"""

    def __init__(
        self,
        failed_files: list[dict],
        *,
        message_id: str = '',
        session_id: str = '',
        domain: str = '',
        time_ms: int = 0,
        message_seq: int = 0,
    ) -> None:
        super().__init__('ATTACHMENT_FILE_VERIFY_FAILED')
        self.status = 424
        self.failed_files = list(failed_files)
        self.payload = {
            'accepted': False,
            'status': 'atomic_rollback',
            'atomic_rollback': True,
            'retryable': True,
            'action': 'REUPLOAD_FILE_AND_RESEND_MESSAGE',
            'error': 'ATTACHMENT_FILE_VERIFY_FAILED',
            'failed_files': list(failed_files),
            'message_id': message_id,
            'session_id': session_id,
            'domain': domain,
            'time_ms': int(time_ms),
            'message_seq': int(message_seq),
        }


def _unparsed_message_result(message: dict, prev_state: dict | None, *, group: bool) -> dict:
    """仅附件或旧采集模板中的群消息只留痕，不调用工作流。"""
    intent = 'GROUP_IGNORED' if group else 'ATTACHMENT_ONLY'
    label = '群聊消息（不解析）' if group else '仅附件（暂不解析）'
    return {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': message['message_id'],
        'conversation_id': message['conversation_id'],
        'version': (prev_state or {}).get('version', 0) if isinstance(prev_state, dict) else 0,
        'processing_status': 'ok',
        'message_intents': [intent],
        'message_analysis': {
            'primary_intent': intent,
            'primary_intent_cn': label,
            'intents': [intent],
            'intents_cn': [label],
            'target_inquiry_ids': [],
            'target_quote_ids': [],
            'target_fuzzy_inquiry_ids': [],
            'attribution_level': 'NONE',
            'attribution_reason': '群消息不参与私聊交易' if group else '消息只含附件，当前工作流不解析该格式',
            'shorthand_recognitions': [],
            'quote_count_in_message': 0,
            'amendment_count_in_message': 0,
            'deal_count_in_message': 0,
            'needs_llm_fallback': False,
            'llm_patch_allowed': False,
            'gate_reasons': [],
            'notices': [],
        },
        'message_items': [],
        'quote_results': [],
        'fuzzy_inquiry_results': [],
        'current_results': [],
        'final_results': [],
        'amendment_results': [],
        'deal_results': [],
        'business_records': [],
        'changes': [],
        'issues': [],
        'state': prev_state,
    }
from huaxia.identity import message_counterparty_org, slot_entity_matches
from huaxia.es_sync_fuzzy import (
    EsFuzzyService,
    business_es_override,
    NoRedirectHandler,
    _url_origin_tuple,
    validate_es_sync_dir,
    validate_outbound_http_url,
)
from huaxia.fuzzy_errors import log_fuzzy_error, match_error_response
from huaxia.integrations import (
    PARSE_LEASE_SECONDS,
    BackgroundIntegrationCoordinator,
    SourceAuthRegistry,
    maintain_parse_lease,
    sign_webhook_payload,
    verify_webhook_signature,
)
from huaxia.master_db_source import MasterDataDbSource
from huaxia.money_brokers import broker_label_id, broker_name
from huaxia.spot_reference import add_reference_risk, prepare_reference
from huaxia.terminal_messages import history_message, private_context_rows, terminal_session_id, terminal_timestamp
from huaxia.tester_replay import ReplayRegistry, validate_tester_result
from huaxia.workflow_candidates import effective_ocr_message, workflow_candidates
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.parser_router import (
    DOMAIN_TO_PARSER,
    PARSER_TO_DOMAIN,
    ParserMasterRouter,
    RouteDecision,
    normalize_parser_target,
)
from huaxia.persistence import (
    BatchIdConflictError,
    MessageIdConflictError,
    StorageConflictError,
    UnifiedRelationalStore,
    build_relational_store_from_env,
    compute_immutable_message_sha256,
    epoch_ms_now,
    image_meta_from_payload,
    legacy_message_digests,
    inquiry_turn_status,
    merge_inquiry_results,
)
from huaxia.repo_parser import RepoPipeline
from huaxia.repo_parser.business_view import build_repo_business_rows
from huaxia.money_fields import money_view_rows
from huaxia.repo_parser.money_rows import collateral_turn_records, displayed_bond, project_money_rows
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.collateral_binding import collateral_inquiry_id, collateral_warnings
from huaxia.repo_parser.fuzzy_enrichment import (
    account_binding,
    enrich_authoritative_ocr_result,
    enrich_repo_result_with_fuzzy_entities,
    reconcile_ocr_review_flags,
)
from huaxia.repo_parser.targets import inquiry_targets, money_effect_blocked, reconcile_money_target
from huaxia.repo_parser.mq_format import build_repo_mq_messages, build_repo_raw_message_mq_item
from huaxia.session_dispatcher import SessionParallelDispatcher, build_session_pair_id
from huaxia.spot_bond_context import SPOT_INTENT_LABELS_CN, is_market_quote_intent
from huaxia.ws_hub import MqWebSocketStreamHub

CST_TZ = timezone(timedelta(hours=8))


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

_FORBIDDEN_DSL_PREFIXES: tuple[str, ...] = ('/etc', '/proc', '/sys', '/dev', '/boot', '/root', '/var/spool')
_INITIAL_ENV_DSL_DIRS: set[Path] = set()


def _is_forbidden_sensitive_path(candidate: Path, resolved: Path, *, raw_is_abs: bool) -> bool:
    if '.ssh' in candidate.parts or '.ssh' in resolved.parts:
        return True
    for pref in _FORBIDDEN_DSL_PREFIXES:
        fp = Path(pref)
        for target_p in ((candidate, resolved) if raw_is_abs else (resolved,)):
            if target_p == fp or fp in target_p.parents:
                return True
        fp_res = fp.resolve()
        if resolved == fp_res or fp_res in resolved.parents:
            return True
    return False


def _allowed_dsl_root_dirs(extra_dirs: set[Path] | None = None) -> list[Path]:
    roots: list[Path] = [
        ROOT.resolve(),
        Path(tempfile.gettempdir()).resolve(),
        Path('/tmp').resolve(),
    ]
    raw_env_dirs = os.environ.get('DIFY_ALLOWED_DSL_DIRS') or ''
    for part in re.split(r'[,:]' if os.pathsep == ':' else r'[;,]', raw_env_dirs):
        s = part.strip()
        if s and not any(ch in s for ch in ('\x00', '\r', '\n')):
            p = Path(s)
            res = (p if p.is_absolute() else (ROOT / p)).resolve()
            if not _is_forbidden_sensitive_path(p, res, raw_is_abs=p.is_absolute()):
                roots.append(res)
    for d in _INITIAL_ENV_DSL_DIRS:
        roots.append(d)
    if extra_dirs:
        for d in extra_dirs:
            roots.append(d)
    return roots


def validate_dsl_path(raw_path: str | Path, *, extra_allowed_dirs: set[Path] | None = None) -> Path:
    """校验 Dify Workflow YAML DSL 路径边界：禁止控制字符、敏感目录、.. 越界及非 .yml/.yaml 文件。"""
    s_raw = str(raw_path)
    if not s_raw.strip() or any(ch in s_raw for ch in ('\x00', '\r', '\n')):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    p = Path(s_raw.strip())
    candidate = p if p.is_absolute() else (ROOT / p)
    resolved = candidate.resolve()
    if _is_forbidden_sensitive_path(p, resolved, raw_is_abs=p.is_absolute()):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    root_resolved = ROOT.resolve()
    if not p.is_absolute():
        if not (resolved == root_resolved or root_resolved in resolved.parents):
            raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    else:
        allowed_roots = _allowed_dsl_root_dirs(extra_allowed_dirs)
        if not any(resolved == ar or ar in resolved.parents for ar in allowed_roots):
            raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    if p.suffix.lower() not in ('.yml', '.yaml') or resolved.suffix.lower() not in ('.yml', '.yaml'):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    if not resolved.exists():
        raise FileNotFoundError(f'DIFY_DSL_NOT_FOUND:{resolved}')
    try:
        st = resolved.stat()
    except OSError as exc:
        raise FileNotFoundError(f'DIFY_DSL_NOT_FOUND:{resolved}') from exc
    if not resolved.is_file() or not stat.S_ISREG(st.st_mode):
        raise ValueError('DIFY_DSL_PATH_FORBIDDEN')
    return resolved


class LiveDify118Client(DifyContextClient):
    """纯标准库线程安全 Dify 1.18 Workflow HTTP 客户端（零第三方依赖，复用 DifyContextClient 熔断与重试）。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        workflow_name: str | None = None,
        timeout: int = 300,
        ca_file: str | None = None,
        require_run_id: bool = True,
        circuit_breaker: bool = True,
    ) -> None:
        validated_url = validate_outbound_http_url(base_url, allow_empty=False).rstrip('/')
        key_clean = api_key.strip()
        if not key_clean:
            raise ValueError('DIFY_API_KEY_EMPTY')
        super().__init__(
            validated_url,
            api_key=key_clean,
            timeout=int(timeout),
            ca_file=(ca_file or '').strip() or None,
            require_run_id=require_run_id,
            circuit_breaker=circuit_breaker,
        )
        self.workflow_name = (workflow_name or '').strip() or None

    def _opener(self):
        local = getattr(self, '_local', None)
        if local is None:
            local = threading.local()
            self._local = local
        op = getattr(local, 'opener', None)
        if op is None:
            ca_file = getattr(self, 'ca_file', None) or (os.environ.get('HTTP_CA_FILE') or '').strip() or None
            ctx = ssl.create_default_context(cafile=ca_file)
            op = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                NoRedirectHandler(),
                urllib.request.HTTPSHandler(context=ctx),
            )
            local.opener = op
        return op

    def probe_info(self) -> dict:
        info = self._request('/info', None)
        actual_name = info.get('name') or ''
        name_matched = True if not self.workflow_name else (actual_name == self.workflow_name)
        return {
            'ok': True,
            'base_url': self.base_url,
            'expected_workflow_name': self.workflow_name,
            'actual_workflow_name': actual_name,
            'name_matched': name_matched,
            'info': info,
        }


def _decode_yaml_double_quoted(raw: str) -> str:
    """纯标准库解码 YAML 双引号多行标量（支持行尾反斜杠续行、转义序列与流式换行折叠）。"""
    out: list[str] = []
    i = 0
    n = len(raw)
    esc_map = {
        'n': '\n',
        'r': '\r',
        't': '\t',
        '0': '\0',
        'a': '\a',
        'b': '\b',
        'f': '\f',
        'v': '\v',
        'e': '\x1b',
        '"': '"',
        '\\': '\\',
        '/': '/',
        ' ': ' ',
        '_': '\xa0',
        'N': '\x85',
        'L': '\u2028',
        'P': '\u2029',
    }
    while i < n:
        ch = raw[i]
        if ch == '\\':
            if i + 1 < n and raw[i + 1] == '\n':
                i += 2
                while i < n and raw[i] in (' ', '\t'):
                    i += 1
                continue
            if i + 1 < n and raw[i + 1] == '\r':
                i += 3 if (i + 2 < n and raw[i + 2] == '\n') else 2
                while i < n and raw[i] in (' ', '\t'):
                    i += 1
                continue
            if i + 1 < n:
                nxt = raw[i + 1]
                if nxt in esc_map:
                    out.append(esc_map[nxt])
                    i += 2
                    continue
                if nxt == 'x' and i + 4 <= n:
                    out.append(chr(int(raw[i + 2 : i + 4], 16)))
                    i += 4
                    continue
                if nxt == 'u' and i + 6 <= n:
                    out.append(chr(int(raw[i + 2 : i + 6], 16)))
                    i += 6
                    continue
                if nxt == 'U' and i + 10 <= n:
                    out.append(chr(int(raw[i + 2 : i + 10], 16)))
                    i += 10
                    continue
            out.append(ch)
            i += 1
        elif ch in (' ', '\t', '\r', '\n'):
            j = i
            while j < n and raw[j] in (' ', '\t'):
                j += 1
            if j < n and raw[j] in ('\r', '\n'):
                nl_count = 0
                i = j
                while i < n and raw[i] in ('\r', '\n', ' ', '\t'):
                    if raw[i] == '\n':
                        nl_count += 1
                    elif raw[i] == '\r' and (i + 1 >= n or raw[i + 1] != '\n'):
                        nl_count += 1
                    i += 1
                out.append(' ' if nl_count == 1 else '\n' * (nl_count - 1))
            else:
                out.append(raw[i:j])
                i = j
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _decode_yaml_single_quoted(raw: str) -> str:
    """纯标准库解码 YAML 单引号多行标量（支持续行缩进剥离、单换行折叠为空格、空行转换行及 '' -> ' 转义）。"""
    out: list[str] = []
    i = 0
    n = len(raw)
    while i < n:
        ch = raw[i]
        if ch == "'" and i + 1 < n and raw[i + 1] == "'":
            out.append("'")
            i += 2
        elif ch in (' ', '\t', '\r', '\n'):
            j = i
            while j < n and raw[j] in (' ', '\t'):
                j += 1
            if j < n and raw[j] in ('\r', '\n'):
                nl_count = 0
                i = j
                while i < n and raw[i] in ('\r', '\n', ' ', '\t'):
                    if raw[i] == '\n':
                        nl_count += 1
                    elif raw[i] == '\r' and (i + 1 >= n or raw[i + 1] != '\n'):
                        nl_count += 1
                    i += 1
                out.append(' ' if nl_count == 1 else '\n' * (nl_count - 1))
            else:
                out.append(raw[i:j])
                i = j
        else:
            out.append(ch)
            i += 1
    return ''.join(out)


def _fold_yaml_block_lines(block_lines: list[str]) -> str:
    """按 YAML 1.2 Section 8.1.3 折叠 '>' 块标量行（保留额外缩进行的换行，折叠普通相邻行单换行为空格）。"""
    if not block_lines:
        return ''
    out_parts: list[str] = []
    idx = 0
    total = len(block_lines)
    while idx < total and block_lines[idx] == '':
        out_parts.append('\n')
        idx += 1
    if idx >= total:
        return ''.join(out_parts)

    prev = block_lines[idx]
    out_parts.append(prev)
    idx += 1
    while idx < total:
        empty_cnt = 0
        while idx < total and block_lines[idx] == '':
            empty_cnt += 1
            idx += 1
        if idx >= total:
            break
        curr = block_lines[idx]
        prev_more = bool(prev) and prev[0] in (' ', '\t')
        curr_more = bool(curr) and curr[0] in (' ', '\t')
        if not prev_more and not curr_more:
            out_parts.append(' ' if empty_cnt == 0 else '\n' * empty_cnt)
        else:
            out_parts.append('\n' * (empty_cnt + 1))
        out_parts.append(curr)
        prev = curr
        idx += 1
    return ''.join(out_parts)


def parse_dify_dsl_code_nodes_stdlib(yaml_text: str) -> dict:
    """纯标准库（零 PyYAML 依赖）解析 Dify 1.18 YAML DSL 中的全部 Python3 Code 节点源码。

    兼容手写顺序（`- id: pre` 在前）与 Dify 1.18 Web 控制台重导出顺序（PyYAML `sort_keys=True` 导致 `- data:` 在前、`id: pre` 在后），
    严格仅在 `workflow:` -> `graph:` -> `nodes:` 的顶层节点块内提取 `data.type == 'code'` 的节点，绝不误匹配 `prompt_template` 内嵌 `- id:`。
    """
    ver_m = re.search(r'^version:\s*[\'"]?([^\'"\r\n#]+)[\'"]?', yaml_text, re.M)
    lines = yaml_text.splitlines(keepends=True)
    total = len(lines)

    def _line_indent_and_stripped(ln: str) -> tuple[int, str]:
        raw_no_nl = ln.rstrip('\r\n')
        stripped = raw_no_nl.lstrip(' ')
        if not stripped or stripped.startswith('#'):
            return -1, ''
        return len(raw_no_nl) - len(stripped), stripped

    def _find_closing_dquote(s: str) -> int:
        j = 0
        while j < len(s):
            if s[j] == '\\':
                j += 2
                continue
            if s[j] == '"':
                return j
            j += 1
        return -1

    def _find_closing_squote(s: str) -> int:
        j = 0
        while j < len(s):
            if s[j] == "'":
                if j + 1 < len(s) and s[j + 1] == "'":
                    j += 2
                    continue
                return j
            j += 1
        return -1

    def _parse_scalar(start_idx: int, key_indent: int, rest_raw: str) -> tuple[str, int]:
        rest = rest_raw.strip()
        ln = lines[start_idx]
        m_blk = re.match(r'^([|>])([+-]|\d+[+-]?|[+-]\d+)?(?:\s+#.*)?$', rest)
        if m_blk:
            style = m_blk.group(1)
            indic = m_blk.group(2) or ''
            chomp = '-' if '-' in indic else ('+' if '+' in indic else 'clip')
            m_dig = re.search(r'\d+', indic)
            explicit_ind = int(m_dig.group(0)) if m_dig else None
            raw_entries: list[tuple[int, str]] = []
            block_indent: int | None = (key_indent + explicit_ind) if explicit_ind is not None else None
            idx = start_idx + 1
            while idx < total:
                bl = lines[idx].rstrip('\r\n')
                stripped = bl.lstrip(' ')
                ind = len(bl) - len(stripped)
                if stripped == '':
                    raw_entries.append((ind, bl))
                    idx += 1
                    continue
                if ind <= key_indent:
                    break
                if block_indent is None:
                    block_indent = ind
                if ind < block_indent:
                    break
                raw_entries.append((ind, bl))
                idx += 1
            eff_indent = block_indent if block_indent is not None else (key_indent + 2)
            block_lines = [txt[eff_indent:] if len(txt) >= eff_indent else '' for _, txt in raw_entries]
            trailing_empties = 0
            while block_lines and block_lines[-1] == '':
                block_lines.pop()
                trailing_empties += 1
            if not block_lines:
                return ('\n' * trailing_empties if chomp == '+' else ''), idx
            core = '\n'.join(block_lines) if style == '|' else _fold_yaml_block_lines(block_lines)
            if chomp == '-':
                return core, idx
            if chomp == '+':
                return core + ('\n' * (1 + trailing_empties)), idx
            return core + '\n', idx

        if rest.startswith('"'):
            q_open = ln.find('"', key_indent)
            first_chunk = ln[q_open + 1 :]
            qpos = _find_closing_dquote(first_chunk)
            if qpos >= 0:
                return _decode_yaml_double_quoted(first_chunk[:qpos]), start_idx + 1
            buf = [first_chunk]
            idx = start_idx + 1
            while idx < total:
                part = lines[idx]
                qpos = _find_closing_dquote(part)
                if qpos >= 0:
                    buf.append(part[:qpos])
                    idx += 1
                    break
                buf.append(part)
                idx += 1
            return _decode_yaml_double_quoted(''.join(buf)), idx

        if rest.startswith("'"):
            q_open = ln.find("'", key_indent)
            first_chunk = ln[q_open + 1 :]
            qpos = _find_closing_squote(first_chunk)
            if qpos >= 0:
                return _decode_yaml_single_quoted(first_chunk[:qpos]), start_idx + 1
            buf = [first_chunk]
            idx = start_idx + 1
            while idx < total:
                part = lines[idx]
                qpos = _find_closing_squote(part)
                if qpos >= 0:
                    buf.append(part[:qpos])
                    idx += 1
                    break
                buf.append(part)
                idx += 1
            return _decode_yaml_single_quoted(''.join(buf)), idx

        m_cmt = re.search(r'\s+#', rest_raw)
        plain = (rest_raw[: m_cmt.start()] if m_cmt else rest_raw).strip()
        return plain, start_idx + 1

    # 1. 提取 app.name（优先从顶层 app: 块提取）
    app_name = ''
    idx = 0
    while idx < total:
        ind, st = _line_indent_and_stripped(lines[idx])
        if ind == 0 and re.match(r'^app:\s*(?:#.*)?$', st):
            idx += 1
            while idx < total:
                sub_ind, sub_st = _line_indent_and_stripped(lines[idx])
                if sub_ind == -1:
                    idx += 1
                    continue
                if sub_ind == 0:
                    break
                m_nm = re.match(r'^name:\s*(.+)$', sub_st)
                if m_nm:
                    app_name, idx = _parse_scalar(idx, sub_ind, m_nm.group(1))
                    break
                idx += 1
            break
        idx += 1
    if not app_name:
        name_m = re.search(r'^\s*name:\s*[\'"]?([^\'"\r\n]+)[\'"]?', yaml_text, re.M)
        if name_m:
            app_name = name_m.group(1).strip()

    # 2. 定位顶层 workflow: -> graph: -> nodes:
    nodes: dict[str, str] = {}
    valid_workflow_dsl = False
    i = 0
    while i < total:
        ind, st = _line_indent_and_stripped(lines[i])
        if ind == 0 and re.match(r'^workflow:\s*(?:#.*)?$', st):
            wf_indent = ind
            i += 1
            graph_indent: int | None = None
            while i < total:
                g_ind, g_st = _line_indent_and_stripped(lines[i])
                if g_ind == -1:
                    i += 1
                    continue
                if g_ind <= wf_indent:
                    break
                if graph_indent is None:
                    graph_indent = g_ind
                if g_ind == graph_indent and re.match(r'^graph:\s*(?:#.*)?$', g_st):
                    i += 1
                    nodes_indent: int | None = None
                    while i < total:
                        n_ind, n_st = _line_indent_and_stripped(lines[i])
                        if n_ind == -1:
                            i += 1
                            continue
                        if n_ind <= graph_indent:
                            break
                        if nodes_indent is None and not n_st.startswith('-'):
                            nodes_indent = n_ind
                        if nodes_indent is not None and n_ind == nodes_indent and re.match(r'^nodes:\s*(\[\s*\])?\s*(?:#.*)?$', n_st):
                            valid_workflow_dsl = True
                            m_inline_empty = re.match(r'^nodes:\s*(\[\s*\])', n_st)
                            i += 1
                            if m_inline_empty:
                                break
                            # 定位 nodes 列表的首个顶层 "- " 节点项缩进
                            while i < total and _line_indent_and_stripped(lines[i])[0] == -1:
                                i += 1
                            if i >= total:
                                break
                            first_ind, first_st = _line_indent_and_stripped(lines[i])
                            if first_ind < nodes_indent or (first_ind == nodes_indent and not (first_st == '-' or first_st.startswith('- '))):
                                break
                            node_item_indent = first_ind

                            # 逐个顶层节点块无序提取 id / data.type / data.code
                            while i < total:
                                while i < total and _line_indent_and_stripped(lines[i])[0] == -1:
                                    i += 1
                                if i >= total:
                                    break
                                cur_ind, cur_st = _line_indent_and_stripped(lines[i])
                                if cur_ind < node_item_indent or (cur_ind == node_item_indent and not (cur_st == '-' or cur_st.startswith('- '))):
                                    break

                                node_id: str | None = None
                                data_type: str | None = None
                                code_src: str | None = None
                                raw_item_ln = lines[i].rstrip('\r\n')
                                m_item = re.match(r'^(\s*-\s+)(.*)$', raw_item_ln)
                                node_key_indent: int | None = None
                                pending_first_kv: str | None = None
                                if m_item and m_item.group(2).strip() and not m_item.group(2).strip().startswith('#'):
                                    node_key_indent = len(m_item.group(1))
                                    pending_first_kv = m_item.group(2).strip()
                                else:
                                    i += 1

                                while i < total:
                                    if pending_first_kv is not None:
                                        k_ind = node_key_indent if node_key_indent is not None else (node_item_indent + 2)
                                        k_st = pending_first_kv
                                        pending_first_kv = None
                                    else:
                                        k_ind, k_st = _line_indent_and_stripped(lines[i])
                                        if k_ind == -1:
                                            i += 1
                                            continue
                                        if k_ind < (node_key_indent if node_key_indent is not None else (node_item_indent + 1)):
                                            break
                                        if k_ind == node_item_indent and (k_st == '-' or k_st.startswith('- ')):
                                            break
                                        if node_key_indent is None:
                                            node_key_indent = k_ind

                                    if k_ind == node_key_indent:
                                        m_nid = re.match(r'^id:\s*(.+)$', k_st)
                                        if m_nid:
                                            val, i = _parse_scalar(i, k_ind, m_nid.group(1))
                                            node_id = val.strip()
                                            continue
                                        if re.match(r'^data:\s*(?:#.*)?$', k_st):
                                            i += 1
                                            data_key_indent: int | None = None
                                            while i < total:
                                                d_ind, d_st = _line_indent_and_stripped(lines[i])
                                                if d_ind == -1:
                                                    i += 1
                                                    continue
                                                if d_ind <= node_key_indent:
                                                    break
                                                if data_key_indent is None and not d_st.startswith('-'):
                                                    data_key_indent = d_ind
                                                if data_key_indent is not None and d_ind == data_key_indent:
                                                    m_dk = re.match(r'^([A-Za-z0-9_-]+):\s*(.*)$', d_st)
                                                    if m_dk:
                                                        d_key, d_rest = m_dk.group(1), m_dk.group(2)
                                                        if d_key == 'type' and d_rest and not d_rest.startswith('#'):
                                                            val, i = _parse_scalar(i, d_ind, d_rest)
                                                            data_type = val.strip()
                                                            continue
                                                        if d_key == 'code' and d_rest and not d_rest.startswith('#'):
                                                            code_src, i = _parse_scalar(i, d_ind, d_rest)
                                                            continue
                                                        if d_rest and not d_rest.startswith('#') and d_rest[0] in ('|', '>', '"', "'"):
                                                            _, i = _parse_scalar(i, d_ind, d_rest)
                                                            continue
                                                i += 1
                                            continue
                                        m_other = re.match(r'^[A-Za-z0-9_-]+:\s*(.+)$', k_st)
                                        if m_other and not m_other.group(1).startswith('#') and m_other.group(1)[0] in ('|', '>', '"', "'"):
                                            _, i = _parse_scalar(i, k_ind, m_other.group(1))
                                            continue
                                    i += 1

                                if node_id and data_type == 'code' and code_src is not None:
                                    nodes[node_id] = code_src
                            break
                        i += 1
                    break
                i += 1
            break
        i += 1

    return {
        'version': ver_m.group(1).strip() if ver_m else '',
        'app_name': app_name,
        'valid_workflow_dsl': valid_workflow_dsl,
        'code_nodes': nodes,
    }


def _build_grounded_money_dsl_events(message: dict, state: dict, *, collateral_mode: bool = False) -> dict:
    """在本地直接编译执行 Dify 资金 DSL 时，为非 fast-path 自然语言语句构建严格符合证据溯源契约的事件输入。"""
    from huaxia import context_engine as ce
    from huaxia.collateral_rules import parse_collateral
    from huaxia.context_fast_rules import FAST_AMOUNT, FAST_RATE, FAST_TENOR, fast_event
    from huaxia.context_guards import (
        cg_account_shape_ok, cg_is_single_term_ack, cg_lender_slot, cg_nonassertive_instruction, cg_strip_broker,
    )

    mid = message['message_id']
    raw = cg_strip_broker(message.get('raw_text'))
    sent = message.get('message_direction') == 'sent'
    active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
    referenced = bool(message.get('reply_to_message_id') or message.get('reply_reference') or message.get('target_quote_id'))
    market = bool(re.search(r'行情|市场价|市场参考|参考价|库存|大盘|今日报价', raw))

    col_parsed = parse_collateral(raw)
    col_items = copy.deepcopy(col_parsed['items']) if col_parsed and col_parsed.get('items') else []
    has_col_keyword = bool(re.search(r'验券|对券|兑券|看(?:一?下)?券|券清单', raw))

    def _payload(events: list[dict]) -> dict:
        out = {'events': events or [{'event_type': 'noop'}]}
        if collateral_mode:
            out['collateral_items'] = col_items
        return out

    def _resolve_target(hint_text: str, candidates: list[dict] | None = None) -> dict | None:
        # 引用、序号、户和期限只用于定位。多笔没有唯一命中时，焦点不能代替证据。
        scope = state if candidates is None else {**state, 'inquiries': candidates}
        ids = inquiry_targets({**message, 'raw_text': hint_text}, scope, {})
        if len(ids) != 1:
            return None
        return next((i for i in active if i['inquiry_id'] in ids), None)

    if cg_is_single_term_ack(raw) or re.search(r'^(?:我(?:们)?|本方)?(?:不(?:要|用|能)?|没(?:有)?|未)(?:再)?(?:出|借|拿|来|要|给|接|\s*\d)', raw):
        return _payload([])

    # 1. 明确撤单 / 取消某笔（支持 "第一笔隔夜取消，第二笔7天保持"）
    if active and re.search(r'取消|撤单|作废|不用了', raw):
        clauses = [c.strip() for c in re.split(r'[，,；;\n]+', raw) if c.strip()]
        cancel_events = []
        for cl in clauses:
            if re.search(r'取消|撤单|作废|不用了', cl) and not re.search(r'保持|保留', cl) and not cg_nonassertive_instruction(cl):
                tgt = _resolve_target(cl)
                if tgt is not None:
                    cancel_events.append({
                        'event_type': 'cancel',
                        'target_id': tgt['inquiry_id'],
                        'source_message_ids': [mid],
                    })
        return _payload(cancel_events)

    # 2. 明确要素追问（如 "这笔要多少万？" / "这笔年利率多少？" / "发哪个户？"）
    if re.search(r'[?？]|多少|啥价|什么价|发哪', raw) and not re.search(r'可以吗|行吗|合适|出吗|出不|借吗', raw):
        q_field = None
        if re.search(r'利率|价格|啥价|什么价|年化', raw):
            q_field = 'rate_pct'
        elif re.search(r'期限|几天|多久', raw):
            q_field = 'tenor'
        elif re.search(r'发哪|哪个户|账户|户名', raw):
            tgt0 = _resolve_target(raw)
            is_borrow = (tgt0 and tgt0['fields'].get('funding_direction') == '借')
            q_field = 'counterparty_account_raw' if is_borrow else 'our_account_raw'
        elif re.search(r'多少|金额|体量', raw):
            q_field = 'amount_wan'
        if q_field:
            ev: dict = {'event_type': 'question', 'question_field': q_field}
            tgt = _resolve_target(raw)
            if tgt is not None:
                ev['target_id'] = tgt['inquiry_id']
            elif active:
                return _payload([])
            return _payload([ev])

    # 3. 回答上一轮 pending_question 的裸数值或简短回复（如 "7300" / "1.463%"）
    pq = state.get('pending_question') or {}
    if pq and active and not referenced and not market:
        q_tid = pq.get('target_id')
        tgt = _resolve_target(raw, [i for i in active if i['inquiry_id'] == q_tid] if q_tid else None)
        if q_tid and not tgt and re.fullmatch(r'(?:' + FAST_RATE + r'|' + FAST_AMOUNT + r')[?？]?', raw, re.I):
            return _payload([])
        if tgt is not None:
            qf = pq.get('question_field')
            if qf == 'amount_wan' and re.fullmatch(r'\d+\s*[?？]?', raw):
                return _payload([fast_event('update', {qf: float(re.match(r'\d+', raw)[0])}, message, tgt)])
            if qf == 'rate_pct' and not re.search(r'[?？]|借|出|融入|融出|折扣|票息|没|不|新开|再来', raw):
                rates = ce._rates(raw)
                if len(rates) == 1 and not ce._amounts(raw) and not ce._source_tenors(raw):
                    return _payload([fast_event('update', {qf: rates[0]}, message, tgt)])

    # 4. 纯验券/对券/债券清单消息（不携带新回购量价）
    is_new_inquiry_marker = bool(re.search(r'另起|再来|再要|另来|另开|新开|另一笔|再借|再出|第[一二三四五六七八九十\d]+笔\s*[:：]?\s*\S*(?:借|出)', raw))
    has_repo_verb = bool(re.search(r'借|出|融入|融出|正回购|逆回购', raw))
    if (col_items or (collateral_mode and has_col_keyword)) and not has_repo_verb:
        if not col_items and has_col_keyword:
            col_items = [{'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': [], 'evidence_text': raw}]
        return {'events': [{'event_type': 'collateral'}], 'collateral_items': col_items}

    # 提取通用有据要素（贪婪匹配至完整期号/类别尾缀，同时遇子句边界词、角色词或第二个「号」止步，防跨子句过吞）
    _ACCT_CHAR = (
        r'(?:(?!(?:这个|那个|而不|不是|或者|还是|对手|对方|本方|我方|改成|改为|(?<!转)换|(?<!信)(?<!通)(?<!公)(?<!专)用|号))'
        r'[A-Za-z0-9\u4e00-\u9fff()（）—–－-])'
    )
    ACCT_PAT = (
        r'(' + _ACCT_CHAR + r'{1,40}'
        r'(?:[0-9一二三四五六七八九十]+号(?:[A-Za-z0-9一二三四五六七八九十]+(?:期|款|类|份额)?)?'
        r'|专户|产品|计划|基金|理财))'
    )
    dir_val = ce._direction_from_source({**message, 'raw_text': raw}, 'sender')
    tenor_set = ce._source_tenors(raw)
    tenor_val = next(iter(tenor_set)) if len(tenor_set) == 1 else None
    rates_all = ce._rates(raw)
    amts_all = ce._amounts(raw)

    def _sender_account(text: str) -> str | None:
        lead = re.sub(r'^(?:(?:今天|今日|昨天|昨日|明天|明日|上午|下午)|(?:另起)?第[0-9一二三四五六七八九十]+笔)[:：，,\s]*', '', text)
        names = [match[1] for match in re.finditer(r'(?:^|[:：，,])\s*([\w（）()—–－-]{2,48})\s*(?=借|出|融入|融出)', lead)
                 if cg_account_shape_ok(match[1], state) and not re.search(r'存单|利率|信用|AAA|AA', match[1], re.I)]
        return names[0] if len(names) == 1 else None

    def _terms(text: str) -> dict:
        fields = {}
        if text == raw:
            direction, tenors, amounts, rates = dir_val, tenor_set, amts_all, rates_all
        else:
            direction = ce._direction_from_source({**message, 'raw_text': text}, 'sender')
            tenors, amounts, rates = ce._source_tenors(text), ce._amounts(text), ce._rates(text)
        if direction:
            fields['funding_direction'] = direction
        for key, values in (('tenor', tenors), ('amount_wan', amounts), ('rate_pct', rates)):
            if len(values) == 1:
                fields[key] = next(iter(values))
        return fields

    sender_slot = 'our_account_raw' if sent else 'counterparty_account_raw'
    send_pattern = r'发(?:到|给)?\s*' + ACCT_PAT
    sender_account = _sender_account(raw)
    if sender_account and sender_account[-1].isdigit():
        amts_all = ce._amounts(raw.replace(sender_account, ' ', 1))
    m_send_acct = re.search(send_pattern, raw)
    lines = [cg_strip_broker(line) for line in ce.funding_lines(raw)]
    # 单行并列的期限、量、价，仅在每段都完整且没有分级条件时等同于分行列示。
    if (len(lines) == 1 and dir_val and not referenced and not m_send_acct and
            not re.search(r'改|调整|取消|不|如果|假如|起步|单笔|[?？]', raw)
            and len(amts_all) == len(rates_all) and 2 <= len(amts_all) <= 40):
        periods = list(re.finditer(FAST_TENOR, raw, re.I))
        if len(periods) == len(amts_all):
            starts = [match.start() for match in periods] + [len(raw)]
            legs = [raw[left:right].strip(' ，,、。\t') for left, right in zip(starts, starts[1:])]
            pair = rf'{FAST_TENOR}\s*(?:{FAST_AMOUNT}[ ，,]+{FAST_RATE}|{FAST_RATE}[ ，,]+{FAST_AMOUNT})'
            if all(re.fullmatch(pair, leg, re.I) for leg in legs):
                lines = [raw[:starts[0]] + legs[0], *legs[1:]]
    if len(lines) >= 2 and len(amts_all) >= 2:
        # 逐笔复述借款户和发单户时，用发单户、期限和原金额交叉核对，仅补缺失的借款户。
        transfers = [line for line in lines if re.search(send_pattern, line)]
        if len(active) > 1 and len(transfers) > 1:
            updates = {}
            for line in transfers:
                target = _resolve_target(line)
                account = _sender_account(line)
                if not target or not account or target['inquiry_id'] in updates:
                    return _payload([])
                known = target['fields']
                lender = cg_lender_slot(known.get('funding_direction'))
                if (lender == sender_slot or not lender or known.get(lender) != re.search(send_pattern, line)[1]
                        or known.get('amount_wan') not in ce._amounts(line)
                        or known.get(sender_slot) not in (None, account)):
                    return _payload([])
                updates[target['inquiry_id']] = fast_event('update', {sender_slot: account}, message, target)
            return _payload(list(updates.values()))

        # 每行必须独立给出金额和户名。多行列出某一笔的要素时，不拆成多笔。
        rows = []
        for line in lines:
            row = _terms(line)
            account = _sender_account(line)
            transfer = re.search(send_pattern, line)
            if not row.get('amount_wan') or not (account or transfer):
                break
            if account:
                row[sender_slot] = account
            lender = cg_lender_slot(row.get('funding_direction') or (active[0]['fields'].get('funding_direction') if len(active) == 1 else None))
            if transfer and lender:
                row[lender] = transfer[1]
            rows.append(row)
        if len(rows) == len(lines):
            if all(row.get(sender_slot) and row.get('funding_direction') for row in rows) and not active:
                return _payload([fast_event('open', row, message) for row in rows])
            if len(active) == 1 and len(transfers) == len(lines):
                # 引擎核验拆笔约定、各笔金额之和及原笔来源后，才允许继承原笔要素。
                total = active[0]['fields'].get('amount_wan')
                split = re.search(r'(?:拆成|分为|分成)\s*[一二三四五六七八九两0-9]+\s*笔', raw) or any(
                    re.search(r'拆\s*[一二三四五六七八九两0-9]+\s*笔', state.get('sources', {}).get(key, {}).get('raw_text', ''))
                    for key in state.get('seen_message_ids', [])[-10:]
                )
                if split and '\n' in raw and total and abs(sum(r['amount_wan'] for r in rows) - total) < 1e-8:
                    return _payload([fast_event('open', row, message) for row in rows])
            return _payload([])

        if (not active and not transfers and not referenced and not cg_nonassertive_instruction(raw)
                and not re.search(r'撤|改|不|如果|假如|或者|起步|单笔|[?？]', raw)):
            # 每一行都必须独立提供期限、金额和报价；没有明示的方向不能凭相邻行反推。
            terms = [_terms(line) for line in lines]
            names = [_sender_account(line) for line in lines]
            if all(t.get('tenor') and t.get('amount_wan') and t.get('rate_pct') is not None for t in terms):
                if {t.get('funding_direction') for t in terms} == {'借', '出'}:
                    if not any(names):
                        return _payload([fast_event('quote', t, message) for t in terms])
                    # 另一行明确另起相反方向时，不从第一行借用户名。
                    if sent and all(n or re.match(r'^(?:本方|我方|我)(?:出|借|融入|融出)', line)
                                    for line, n in zip(lines, names, strict=True)):
                        return _payload([fast_event('open', {**t, **({sender_slot:n} if n else {})}, message)
                                         for t, n in zip(terms, names, strict=True)])
                if (names[0] and not any(names[1:]) and dir_val and terms[0].get('funding_direction') == dir_val
                        and all(re.match(r'(?:出|借|融入|融出)?\s*' + FAST_TENOR, line, re.I) for line in lines[1:])
                        and not re.search(r'另|各自', raw)):
                    # 单一产品的多档清单：首行给出户名和方向，其余行从期限开始。
                    return _payload([fast_event('open', {**t, sender_slot: names[0], 'funding_direction': dir_val},
                                                message) for t in terms])

    # 5. 针对已有询价的修改 / 补充发单户（如 "上面这笔利率改成1.543%"、"还是这笔，再增加650万，总计5450万"、"更正这笔本方户为..."、"发海岳信托锦程8号"）
    is_update_phrasing = bool(
        re.search(
            r'这笔|上面|刚才|其余沿用|其他不动|改成|改为|改到|改用|换成|换为|换用|改户|换户|更正|调整|减到|减至|再?增加|再?减少|总计|合计|^好[，,\s].*发',
            raw,
        )
        or (not has_repo_verb and m_send_acct)
    )
    if active and is_update_phrasing and not is_new_inquiry_marker:
        tgt = _resolve_target(raw)
        if (len(active) > 1 and m_send_acct and len(amts_all) == 1 and not referenced
                and not re.search(r'第.{1,3}笔|改|更正|调整', raw)):
            # 复用同一发单户时，不能把另一笔已确定的量写回旧笔。
            matching = [i for i in active if i['fields'].get('amount_wan') == amts_all[0]]
            if not matching and tenor_val and len(rates_all) == 1:
                matching = [
                    i for i in active if i.get('status') == 'draft' and i['fields'].get('tenor') == tenor_val
                    and i['fields'].get('rate_pct') == rates_all[0] and cg_lender_slot(i['fields'].get('funding_direction')) == sender_slot
                    and not i['fields'].get(sender_slot)
                ]
            tgt = _resolve_target(raw, matching)
        if tgt is None:
            return _payload([])
        upd_fields: dict = {}
        amount_delta: float | None = None

        m_our_fix = re.search(
            r'(?:本方户|我方户|本方账户|我方账户|本方产品|我方产品|账户)'
            r'(?:[A-Za-z0-9\u4e00-\u9fff()（）—–－-]{0,30}?)?'
            r'(?:更正|修改|改|换)?(?:为|成|用)\s*' + ACCT_PAT,
            raw,
        )
        if m_our_fix and re.search(r'(?:对手方?|对方|你方|贵方|贵司)\s*$', raw[:m_our_fix.start()]):
            m_our_fix = None
        if not m_our_fix:
            cand_fix = re.search(
                r'(?:更正|修改|改|换)(?:这笔|该笔)?(?:本方户|我方户|本方账户|我方账户|本方产品|我方产品|账户|户名|户)?(?:为|成|用)\s*' + ACCT_PAT,
                raw,
            )
            if cand_fix and not re.search(r'(?:对手方?|对方|你方|贵方|贵司)', raw[:cand_fix.start()]):
                m_our_fix = cand_fix
        if m_our_fix:
            upd_fields['our_account_raw'] = m_our_fix.group(1)

        if m_send_acct:
            lender = cg_lender_slot(tgt['fields'].get('funding_direction') or dir_val)
            if lender:
                if tgt['fields'].get(lender) not in (None, m_send_acct[1]) and not re.search(r'改|更正|调整|换', raw):
                    return _payload([])
                upd_fields[lender] = m_send_acct[1]
            if len(amts_all) == 1:
                upd_fields['amount_wan'] = amts_all[0]

        if len(rates_all) == 1 and (re.search(r'利率|价格|改|更正|调', raw) or tgt['fields'].get('rate_pct') is None):
            upd_fields['rate_pct'] = rates_all[0]

        m_tot = re.search(
            r'(?:总计|合计|改成|改为|改到|调整[为到至]?|更正为|减到|减至|以(?=[^、，,。；;]*为准))\s*[:：]?\s*([0-9]+(?:\.[0-9]+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元))',
            raw,
            re.I,
        )
        if m_tot:
            tot_vals = ce._amounts('金额 ' + m_tot.group(1))
            if tot_vals and tot_vals[0] in amts_all:
                upd_fields['amount_wan'] = tot_vals[0]
        elif len(amts_all) == 1 and (tgt['fields'].get('amount_wan') is None or re.search(
                r'(?:kw|k|w|e|亿|万|元)\s*[，,。]?\s*(?:改成|改为|调整|总计|合计)', raw, re.I)):
            upd_fields['amount_wan'] = amts_all[0]
        else:
            m_del = re.search(
                r'(加|增加|多发|减|减少|少发|少借)\s*([0-9]+(?:\.[0-9]+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元))',
                raw,
                re.I,
            )
            if m_del and tgt['fields'].get('amount_wan'):
                d_vals = ce._amounts('金额 ' + m_del.group(2))
                if d_vals:
                    sign = -1.0 if m_del.group(1) in ('减', '减少', '少发', '少借') else 1.0
                    amount_delta = sign * d_vals[0]

        if tenor_val and re.search(r'期限.*(?:改|更正)', raw):
            upd_fields['tenor'] = tenor_val

        if upd_fields or amount_delta is not None:
            ev = fast_event('update', upd_fields, message, tgt)
            ev['source_message_ids'] = [mid]
            if amount_delta is not None:
                ev['amount_delta_wan'] = amount_delta
            return _payload([ev])

    # 6. 新建具体资金询价单 (`open`) vs 市场库存广播 (`quote`)
    request = bool(re.search(r'拿|给我|有合适|接|(?:出|借)(?:吗|不)', raw)
                   or amts_all and re.search(r'(?:我|再)?(?:来|要|收)\s*\d', raw))
    is_inventory_broadcast = (
        not (sender_account or m_send_acct or request or is_new_inquiry_marker)
        and not re.search(r'(?<!不)(?<!没)(?<!未)出给', raw)
        and (
            market or re.search(r'继续出|还剩|量大可出|单笔\s*\d|押券宽松|压券松|压券宽松|早~', raw)
            or (dir_val and (
                len(lines) > 1 or len(tenor_set) > 1 or len(rates_all) > 1
                or re.search(r'信用|押券|存单|整量|散量|早还|\d\s*\+\s*\d', raw)
                or (not sent and (tenor_val or amts_all or rates_all) and not re.search(r'[?？]|吗|不$', raw))
            ))
        )
    )
    if is_inventory_broadcast:
        q_events = []
        for line in lines:
            fields = _terms(line)
            if dir_val and fields:
                fields.setdefault('funding_direction', dir_val)
            if len(lines) == 1 and len(tenor_set) > 1 and len(rates_all) == 1 and len(amts_all) <= 1:
                # 共用一个明确报价的多期限由引擎按同一来源展开。
                fields['tenor'] = ce._tenor(re.search(FAST_TENOR, line, re.I)[0])
            if fields:
                q_events.append(fast_event('quote', fields, message))
        return _payload(q_events)

    open_fields = _terms(raw)
    if sender_account:
        open_fields[sender_slot] = sender_account
    lender = cg_lender_slot(dir_val)
    if m_send_acct and lender:
        open_fields.setdefault(lender, m_send_acct[1])

    m_chugei = re.search(r'(?<!不)(?<!没)(?<!未)出给\s*([A-Za-z0-9\u4e00-\u9fff()（）-]+)(?:/([A-Za-z0-9\u4e00-\u9fff()（）-]+))?', raw)
    if m_chugei:
        cg_p1, cg_p2 = m_chugei.group(1), m_chugei.group(2)
        if message.get('message_direction') == 'sent' or not has_explicit_own_institution_evidence(
            cg_p1, extract_identity_profile(message, state)
        ):
            if cg_p2:
                open_fields.setdefault('counterparty_institution_raw', cg_p1)
                open_fields.setdefault('counterparty_account_raw', cg_p2)
            elif re.search(r'(?:[0-9一二三四五六七八九十]+号|专户|产品|计划|基金)$', cg_p1):
                open_fields.setdefault('counterparty_account_raw', cg_p1)
            else:
                open_fields.setdefault('counterparty_institution_raw', cg_p1)
        elif cg_p2:
            open_fields.setdefault('our_account_raw', cg_p2)

    # 无主动开单语义的裸要素仅能补充一笔。补充不能覆盖不同方向，也不能把询价中的量改成库存。
    target = _resolve_target(raw)
    if not target and sender_account and dir_val and not (amts_all or rates_all or tenor_set or referenced):
        drafts = [i for i in active if i.get('status') == 'draft' and i['fields'].get('funding_direction') == dir_val
                  and not i['fields'].get(sender_slot)]
        target = _resolve_target(raw, drafts)
        if len(drafts) > 1 and not target and not is_new_inquiry_marker:
            return _payload([])
    if target and not is_new_inquiry_marker and not m_chugei:
        known = target['fields']
        if not request and open_fields and all(known.get(k) == value for k, value in open_fields.items()):
            return _payload([])
        short = re.match(r'^(\d{2})\s*(?:给你|给吧|给|就按)', raw)
        if short and target.get('price_under_negotiation') and not re.search(r'[?？]|吗|不|没', raw):
            basis = ce._shorthand_basis(state, message)
            if basis:
                rate = round(basis[0] + int(short[1]) / 100, 2)
                return _payload([fast_event('update', {'rate_pct': rate}, message, target)])
        if not open_fields and re.fullmatch(r'[\w（）()—–－-]{2,48}', raw) and cg_account_shape_ok(raw, state):
            slot = cg_lender_slot(known.get('funding_direction'))
            if slot and not known.get(slot) and (slot == sender_slot or pq.get('question_field') == slot):
                return _payload([fast_event('update', {slot: raw}, message, target)])
        if not sender_account and not m_send_acct and not dir_val and not request:
            if len(rates_all) == 1 and not amts_all and not re.search(r'[?？]|吗|不|没|折|票息', raw):
                return _payload([fast_event('update', {'rate_pct': rates_all[0]}, message, target)])
            if len(amts_all) == 1 and not rates_all and not re.search(r'[?？]|吗|不|没|折|券', raw):
                if known.get('amount_wan') is None or re.search(r'只剩|剩下|金额|就按', raw):
                    return _payload([fast_event('update', {'amount_wan': amts_all[0]}, message, target)])
        if open_fields and not request and not m_send_acct and not rates_all and not amts_all and not tenor_val:
            supplement = {k: v for k, v in open_fields.items() if not known.get(k)}
            if not sender_account or known.get(sender_slot) in (None, sender_account):
                if not dir_val or known.get('funding_direction') in (None, dir_val):
                    return _payload([fast_event('update', supplement, message, target)] if supplement else [])
        if (sender_account or m_send_acct) and all(known.get(k) in (None, v) for k, v in open_fields.items()):
            return _payload([fast_event('update', open_fields, message, target)])

    # 只承接对向且期限、方向唯一的有效行情；利率交给引擎检查起量、条件、时序和来源。
    event = fast_event('open', open_fields, message)
    if not dir_val and (request or (tenor_val and amts_all)) and not is_new_inquiry_marker:
        quotes = [
            q for q in state.get('quotes', [])
            if q.get('message_direction') != message.get('message_direction')
            and q.get('status') not in ('withdrawn', 'cancelled')
            and q.get('source_text_complete') is not False and q.get('review_status') != 'needs_clarification'
            and not q.get('superseded_by_quote_id')
            and ce._instant(q) <= ce._instant(message)
            and q['fields'].get('funding_direction') and q['fields'].get('tenor')
            and (not tenor_val or q['fields']['tenor'] == tenor_val)
            and all(ce._proof_complete(q['field_sources'].get(k), state) for k in ('funding_direction', 'tenor'))
        ]
        if len({(q['fields']['tenor'], q['fields']['funding_direction']) for q in quotes}) == 1:
            quote = max(quotes, key=ce._instant)
            for key in ('funding_direction', 'tenor'):
                if key not in open_fields:
                    open_fields[key] = quote['fields'][key]
                    event['field_sources'][key] = quote['field_sources'][key]['message_ids']

    has_order = (
        (sender_account or m_chugei or m_send_acct) and (dir_val or amts_all or tenor_val)
        or (dir_val and (tenor_val or amts_all))
        or (tenor_val and len(amts_all) == 1)
        or (request or is_new_inquiry_marker) and open_fields
    )
    if has_order:
        events_list = [event]
        if collateral_mode and (col_items or has_col_keyword):
            events_list.append({'event_type': 'collateral'})
            if not col_items:
                col_items = [{'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': [], 'evidence_text': raw}]
        return _payload(events_list)

    if (
        target
        and re.search(r'^\s*(?:好|好的|可以|行|收到|ok|done|成交)(?:$|[!！。.~～，,\s])', raw, re.I)
        and not re.search(r'[?？]|不|但|不过|改|等一下|等下|问下|问一下', raw)
    ):
        return _payload([{'event_type': 'ack', 'target_id': target['inquiry_id']}])
    return _payload([])


_DSL_STAT_CACHE: OrderedDict[tuple[str, str, int, int], DifyDslNodeExecutor] = OrderedDict()
_DSL_EXECUTOR_CACHE: OrderedDict[tuple[str, str, str], DifyDslNodeExecutor] = OrderedDict()
_DSL_CACHE_LOCK = threading.Lock()


def get_or_compile_dsl_executor(dsl_path: Path | str, *, domain: str, extra_allowed_dirs: set[Path] | None = None) -> DifyDslNodeExecutor:
    resolved = validate_dsl_path(dsl_path, extra_allowed_dirs=extra_allowed_dirs)
    st = resolved.stat()
    stat_key = (domain, str(resolved), st.st_mtime_ns, st.st_size)
    with _DSL_CACHE_LOCK:
        cached_stat = _DSL_STAT_CACHE.get(stat_key)
        if cached_stat is not None:
            _DSL_STAT_CACHE.move_to_end(stat_key)
            return cached_stat
    raw_bytes = resolved.read_bytes()
    sha = hashlib.sha256(raw_bytes).hexdigest()
    sha_key = (domain, str(resolved), sha)
    with _DSL_CACHE_LOCK:
        cached_sha = _DSL_EXECUTOR_CACHE.get(sha_key)
        if cached_sha is not None:
            _DSL_EXECUTOR_CACHE.move_to_end(sha_key)
            _DSL_STAT_CACHE[stat_key] = cached_sha
            while len(_DSL_STAT_CACHE) > 32:
                _DSL_STAT_CACHE.popitem(last=False)
            return cached_sha
    built = DifyDslNodeExecutor(resolved, domain=domain, raw_bytes=raw_bytes, extra_allowed_dirs=extra_allowed_dirs)
    with _DSL_CACHE_LOCK:
        _DSL_EXECUTOR_CACHE[sha_key] = built
        while len(_DSL_EXECUTOR_CACHE) > 32:
            _DSL_EXECUTOR_CACHE.popitem(last=False)
        _DSL_STAT_CACHE[stat_key] = built
        while len(_DSL_STAT_CACHE) > 32:
            _DSL_STAT_CACHE.popitem(last=False)
    return built


class DifyDslNodeExecutor:
    """纯标准库实时加载并编译执行 Dify 1.18 YAML DSL 工作流中的 Python3 Code 节点（零预置 Mock 数据）。"""

    def __init__(
        self,
        dsl_path: Path | str,
        *,
        domain: str,
        raw_bytes: bytes | None = None,
        extra_allowed_dirs: set[Path] | None = None,
    ) -> None:
        self.domain = domain
        self.dsl_path = validate_dsl_path(dsl_path, extra_allowed_dirs=extra_allowed_dirs)
        content_bytes = raw_bytes if raw_bytes is not None else self.dsl_path.read_bytes()
        self.sha256 = hashlib.sha256(content_bytes).hexdigest()
        self.dsl_name = self.dsl_path.name
        parsed = parse_dify_dsl_code_nodes_stdlib(content_bytes.decode('utf-8'))
        if not parsed.get('valid_workflow_dsl') or not parsed.get('code_nodes'):
            raise ValueError(f'INVALID_DIFY_WORKFLOW_DSL:{self.dsl_path}')
        self.dsl_version = parsed['version']
        self.app_name = parsed['app_name']
        self._mains: dict[str, object] = {}
        for node_id, code_src in parsed['code_nodes'].items():
            ns: dict = {}
            exec(compile(code_src, f'{self.dsl_path}#{node_id}', 'exec'), ns)
            if 'main' in ns and callable(ns['main']):
                self._mains[node_id] = ns['main']
        if 'pre' not in self._mains:
            raise ValueError(f'DIFY_DSL_MISSING_PRE_NODE:{self.dsl_path}')

    @property
    def compiled_nodes(self) -> list[str]:
        return list(self._mains.keys())

    def metadata(self) -> dict:
        try:
            rel = str(self.dsl_path.relative_to(ROOT))
        except ValueError:
            rel = str(self.dsl_path)
        return {
            'domain': self.domain,
            'dsl_path': rel,
            'dsl_name': self.dsl_name,
            'dsl_version': self.dsl_version,
            'app_name': self.app_name,
            'sha256': self.sha256,
            'compiled_nodes': self.compiled_nodes,
        }

    def _call_node(self, node_id: str, **kwargs) -> dict:
        fn = self._mains.get(node_id)
        if fn is None:
            raise KeyError(f'DSL_NODE_NOT_FOUND:{node_id}')
        return fn(**kwargs)

    def execute_spot_bond(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        master_data_json: str = '[]',
        *,
        images_present: bool | None = None,
        ocr_output: str = '',
    ) -> tuple[dict, str]:
        msg_json = json.dumps(message, ensure_ascii=False)
        st_json = workflow_state_input(prev_state)
        hist_json = json.dumps(history[-16:], ensure_ascii=False)
        raw_img_flag = bool(message.get('images_present', False)) if images_present is None else bool(images_present)
        eff_ocr = str(ocr_output or message.get('ocr_output') or '').strip()
        # 本地纯标准库 DSL 无内嵌 Vision 模型：当无 OCR 文本时以 images_present=False 进入 pre 安全落为 needs_clarification / IMAGE_ORIGINAL_MISSING
        can_run_vision = bool(raw_img_flag and eff_ocr)
        prep = self._call_node(
            'pre',
            message_json=msg_json,
            state_json=st_json,
            history_json=hist_json,
            images_present=can_run_vision,
            master_data_json=master_data_json,
        )
        _restore_side_outputs = restore_workflow_side_outputs

        if prep.get('fast') == 'yes' or 'textprompt' not in self._mains:
            res = _restore_side_outputs(loads_workflow_object(prep['result_json'], 'result'), prep)
            res['state'] = loads_workflow_object(prep['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#pre@{self.sha256[:8]}'

        prompt_node = 'imageprompt' if (prep.get('image_mode') == 'yes' and 'imageprompt' in self._mains) else 'textprompt'
        p_out = self._call_node(
            prompt_node,
            message_json=prep.get('message_json') or msg_json,
            state_json=prep['state_json'],
            history_json=prep.get('history_json') or hist_json,
            ocr_output=eff_ocr,
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        if p_out.get('security_blocked') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(p_out['result_json'], 'result'), p_out)
            res['state'] = loads_workflow_object(p_out['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#{prompt_node}@{self.sha256[:8]}'

        merge_node = 'imagemerge' if (prompt_node == 'imageprompt' and 'imagemerge' in self._mains) else 'textmerge'
        fin = self._call_node(
            merge_node,
            model_output='',
            message_json=p_out.get('message_json') or msg_json,
            state_json=prep['state_json'],
            master_data_json=prep.get('master_data_json', master_data_json),
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        res = _restore_side_outputs(loads_workflow_object(fin['result_json'], 'result'), fin)
        res['state'] = loads_workflow_object(fin['state_json'], 'state')
        return res, f'dify-dsl:{self.dsl_name}#{merge_node}@{self.sha256[:8]}'

    def execute_money_market(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        master_data_json: str = '[]',
        *,
        images_present: bool | None = None,
        ocr_output: str = '',
    ) -> tuple[dict, str]:
        result, tag = self._execute_money_nodes(
            message, prev_state, history, master_data_json, images_present=images_present, ocr_output=ocr_output,
        )
        return reconcile_money_target(message, prev_state, result), tag

    def _execute_money_nodes(
        self, message, prev_state, history, master_data_json, *, images_present, ocr_output,
    ):
        eff_msg = message
        rule = validate_deal_condition_rule(message.get('deal_condition_rule')) or validate_deal_condition_rule(
            os.environ.get('REPO_DEAL_CONDITION_RULE'))
        if rule:
            eff_msg = dict(message, deal_condition_rule=rule)
        msg_json = json.dumps(eff_msg, ensure_ascii=False)
        st_json = workflow_state_input(prev_state)
        hist_json = json.dumps(history[-16:], ensure_ascii=False)
        raw_img_flag = bool(message.get('images_present', False)) if images_present is None else bool(images_present)
        eff_ocr = str(ocr_output or message.get('ocr_output') or '').strip()
        can_run_vision = bool(raw_img_flag and eff_ocr)
        prep = self._call_node(
            'pre',
            message_json=msg_json,
            state_json=st_json,
            history_json=hist_json,
            images_present=can_run_vision,
            master_data_json=master_data_json,
        )
        _restore_side_outputs = restore_workflow_side_outputs

        if prep.get('fast') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(prep['result_json'], 'result'), prep)
            res['state'] = loads_workflow_object(prep['state_json'], 'state')
            # 引用、档位和报户由本地与远端共用的 reconcile_money_target 核实，保留原消息引用。
            return res, f'dify-dsl:{self.dsl_name}#pre@{self.sha256[:8]}'

        eff_msg_json = prep['message_json'] if prep.get('message_json') and prep['message_json'] != '{}' else msg_json
        prompt_node = 'imageprompt' if (prep.get('image_mode') == 'yes' and 'imageprompt' in self._mains) else 'textprompt'
        p_out = self._call_node(
            prompt_node,
            message_json=eff_msg_json,
            state_json=prep['state_json'],
            history_json=prep.get('history_json') or hist_json,
            ocr_output=eff_ocr,
            security_base_state_json=prep.get('security_base_state_json', ''),
        )
        if p_out.get('security_blocked') == 'yes':
            res = _restore_side_outputs(loads_workflow_object(p_out['result_json'], 'result'), p_out)
            res['state'] = loads_workflow_object(p_out['state_json'], 'state')
            return res, f'dify-dsl:{self.dsl_name}#{prompt_node}@{self.sha256[:8]}'

        col_mode = p_out.get('collateral_mode') == 'yes'
        if prompt_node == 'imageprompt':
            merge_node = 'imagecollateralmerge' if (col_mode and 'imagecollateralmerge' in self._mains) else ('imagemerge' if 'imagemerge' in self._mains else 'textmerge')
        else:
            merge_node = 'textcollateralmerge' if (col_mode and 'textcollateralmerge' in self._mains) else 'textmerge'
        cur_state = loads_workflow_object(prep['state_json'], 'state')
        grounded_payload = _build_grounded_money_dsl_events(
            loads_workflow_field(p_out.get('message_json') or eff_msg_json, 'message'),
            cur_state,
            collateral_mode=col_mode,
        )
        try:
            fin = self._call_node(
                merge_node,
                model_output=json.dumps(grounded_payload, ensure_ascii=False),
                message_json=p_out.get('message_json') or eff_msg_json,
                state_json=prep['state_json'],
                master_data_json=prep.get('master_data_json', master_data_json),
                security_base_state_json=prep.get('security_base_state_json', ''),
            )
        except Exception:
            safe_noop = {'events': [{'event_type': 'noop'}], 'collateral_items': []} if col_mode else {'events': [{'event_type': 'noop'}]}
            fin = self._call_node(
                merge_node,
                model_output=json.dumps(safe_noop, ensure_ascii=False),
                message_json=p_out.get('message_json') or eff_msg_json,
                state_json=prep['state_json'],
                master_data_json=prep.get('master_data_json', master_data_json),
                security_base_state_json=prep.get('security_base_state_json', ''),
            )
        res = _restore_side_outputs(loads_workflow_object(fin['result_json'], 'result'), fin)
        res['state'] = loads_workflow_object(fin['state_json'], 'state')
        return res, f'dify-dsl:{self.dsl_name}#{merge_node}@{self.sha256[:8]}'


MONEY_INTENT_LABELS_CN = {
    'OPEN': '新建资金询价',
    'NEW_INQUIRY': '新建资金询价',
    'NEW_QUOTE': '回购市场报价',
    'DEAL_CONFIRMED': '成交要素确认',
    'DEAL_CANCELLED': '撤销成交',
    'DEAL_MODIFIED': '修改成交',
    'AMBIGUOUS': '待核对询价',
    'DUPLICATE_IGNORED': '重复消息已忽略',
    'MODIFY': '修改询价要素',
    'UPDATE': '修改询价要素',
    'AMENDMENT': '修改询价要素',
    'QUOTE': '回购市场报价',
    'REPO_QUOTE': '回购市场报价',
    'REPO_ELEMENTS': '回购询价要素',
    'SUPPLEMENT': '补充询价要素',
    'OTHER': '业务辅助沟通',
    'COLLATERAL': '押券/验券协商',
    'COLLATERAL_REQUEST': '验券/对券请求',
    'COLLATERAL_RESULT': '验券/对券结果',
    'BOND_LIST': '质押债券清单',
    'QUESTION': '要素追问',
    'CLARIFICATION': '要素追问/澄清',
    'ACK': '收到确认',
    'NOOP': '日常沟通',
    'CHAT': '日常沟通',
    'CANCEL': '撤单作废',
    'REMINDER': '催办提醒',
    'SECURITY_BLOCKED': '安全策略拦截',
}

MONEY_STATUS_LABELS_CN = {
    'confirmed': '要素已齐备确认',
    'draft': '询价草稿（待补要素）',
    'needs_clarification': '待人工澄清/确认修改',
    'cancelled': '已撤单作废',
    'ok': '已解析',
    'quote_only': '市场行情记录',
    'collateral_only': '验券/押券记录',
    'security_blocked': '安全策略拦截',
}

MONEY_FIELD_LABELS_CN = {
    'our_account_raw': '本方产品账户',
    'counterparty_account_raw': '对手产品账户',
    'counterparty_institution_raw': '对手机构名称',
    'funding_direction': '本方借/出方向',
    'huaxia_repo_direction': '华夏回购方向',
    'tenor': '期限',
    'amount_wan': '金额(万元)',
    'rate_pct': '年利率(%)',
    'our_trader_raw': '本方交易员',
    'counterparty_trader_raw': '对手交易员',
}

DEAL_STAGE_LABELS_CN = {
    'broker_ticket': '经纪商正式成交单',
    'oral_done': '口头Done成交确认',
    'first_confirm': '机器人首次成交确认',
    'double_confirm': '机器人二次成交确认',
    'robot_confirm': '机器人成交确认',
    'summary_ticket': '单券成交汇总单',
}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


def cst_now_iso() -> str:
    return datetime.now(CST_TZ).isoformat(timespec='seconds')


def mask_api_key(key: str | None) -> str:
    s = (key or '').strip()
    if not s:
        return ''
    if len(s) <= 8:
        return s[:2] + '***'
    return f'{s[:6]}...{s[-4:]}'


def _parse_env_value(raw_val: str) -> str:
    """解析 `.env` 单行值：支持双引号内 `\\\"` / `\\\\` 转义还原、单引号包裹及未加引号值的行内 ` #` 注释剥离。"""
    v_lstrip = raw_val.lstrip()
    if v_lstrip.startswith('"'):
        buf: list[str] = []
        i = 1
        closed = False
        while i < len(v_lstrip):
            ch = v_lstrip[i]
            if ch == '\\' and i + 1 < len(v_lstrip):
                nxt = v_lstrip[i + 1]
                if nxt == '"':
                    buf.append('"')
                elif nxt == '\\':
                    buf.append('\\')
                elif nxt == 'n':
                    buf.append('\n')
                elif nxt == 'r':
                    buf.append('\r')
                elif nxt == 't':
                    buf.append('\t')
                else:
                    buf.append('\\')
                    buf.append(nxt)
                i += 2
                continue
            if ch == '"':
                closed = True
                break
            buf.append(ch)
            i += 1
        if closed:
            return ''.join(buf)
        return v_lstrip.strip()
    if v_lstrip.startswith("'"):
        end_idx = v_lstrip.find("'", 1)
        if end_idx >= 1 and (not v_lstrip[end_idx + 1 :].strip() or v_lstrip[end_idx + 1 :].lstrip().startswith('#')):
            return v_lstrip[1:end_idx]
        return v_lstrip.strip()
    m_cmt = re.search(r'\s+#', raw_val)
    if m_cmt:
        raw_val = raw_val[: m_cmt.start()]
    return raw_val.strip()


def _format_env_value(raw_val: str) -> str:
    if any(ch in raw_val for ch in ('\r', '\n', '\x00')):
        raise ValueError('ENV_VALUE_NEWLINE_FORBIDDEN')
    needs_quote = (
        (bool(raw_val) and (raw_val[0].isspace() or raw_val[-1].isspace()))
        or ('#' in raw_val)
        or ('"' in raw_val)
        or ("'" in raw_val)
    )
    if needs_quote:
        escaped = raw_val.replace('\\', '\\\\').replace('"', '\\"')
        return f'"{escaped}"'
    return raw_val


def load_env_file(path: Path | None, *, override: bool = False) -> Path | None:
    if path is None:
        return None
    resolved = path if path.is_file() else (ROOT / path if not path.is_absolute() and (ROOT / path).is_file() else path)
    if not resolved.is_file():
        return resolved
    for raw in resolved.read_text(encoding='utf-8-sig').splitlines():
        line = raw.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        k, raw_v = raw.split('=', 1)
        k = k.strip()
        if k.startswith('export '):
            k = k[7:].strip()
        v = _parse_env_value(raw_v)
        if k and (override or k not in os.environ):
            os.environ[k] = v
    return resolved


def _replace_env_file(path: Path, content: bytes):
    # 同目录原子替换。任何失败都保留完整的上一版配置，临时文件只属于本次写入。
    path = path.resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.hx-env-', suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as out:
            out.write(content)
            out.flush()
            os.fsync(out.fileno())
        if path.is_file():
            os.chmod(name, stat.S_IMODE(path.stat().st_mode))
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def persist_env_updates(env_path: Path, updates: dict[str, str]) -> None:
    """将工作流配置变更无损写回 `.env` 文件（保留原有注释与顺序，严格拦截键名非法与换行注入）。"""
    formatted_updates: dict[str, str] = {}
    for k, raw_v in updates.items():
        if not isinstance(k, str) or any(ch in k for ch in ('\r', '\n', '\x00')):
            raise ValueError('ENV_VALUE_NEWLINE_FORBIDDEN')
        if not re.fullmatch(r'^[A-Za-z_][A-Za-z0-9_]*$', k):
            raise ValueError(f'ENV_KEY_INVALID:{k}')
        val_str = '' if raw_v is None else str(raw_v)
        formatted_updates[k] = _format_env_value(val_str)

    lines = env_path.read_text(encoding='utf-8').splitlines() if env_path.is_file() else []
    remaining = dict(formatted_updates)
    out_lines: list[str] = []
    for ln in lines:
        stripped = ln.strip()
        if stripped and not stripped.startswith('#') and '=' in stripped:
            k = stripped.split('=', 1)[0].strip()
            if k.startswith('export '):
                k = k[7:].strip()
            if k in remaining:
                out_lines.append(f'{k}={remaining.pop(k)}')
                continue
        out_lines.append(ln)
    for k, fv in remaining.items():
        out_lines.append(f'{k}={fv}')
    _replace_env_file(env_path, ('\n'.join(out_lines) + '\n').encode('utf-8'))


def setup_receiver_logger(log_dir: Path) -> logging.Logger:
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('huaxia.msg_receiver')
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    logger.propagate = False
    fmt = logging.Formatter(
        fmt='%(asctime)s.%(msecs)03d [%(levelname)s] [%(threadName)s] %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
    )
    all_handler = RotatingFileHandler(
        log_dir / 'msg-receiver.log', maxBytes=25 * 1024 * 1024, backupCount=5, encoding='utf-8'
    )
    all_handler.setFormatter(fmt)
    deliver_handler = RotatingFileHandler(
        log_dir / 'msg-receiver-deliver.log', maxBytes=15 * 1024 * 1024, backupCount=4, encoding='utf-8'
    )
    deliver_handler.setFormatter(fmt)
    deliver_handler.addFilter(lambda rec: '[DELIVER]' in rec.getMessage())
    err_handler = RotatingFileHandler(
        log_dir / 'msg-receiver-error.log', maxBytes=10 * 1024 * 1024, backupCount=3, encoding='utf-8'
    )
    err_handler.setLevel(logging.WARNING)
    err_handler.setFormatter(fmt)
    console = logging.StreamHandler(sys.stderr)
    console.setFormatter(fmt)
    logger.addHandler(all_handler)
    logger.addHandler(deliver_handler)
    logger.addHandler(err_handler)
    logger.addHandler(console)
    return logger


def _inquiry_view_fields(item: dict) -> dict:
    """兼容平铺的旧字段与同版快照中补齐的嵌套字段。"""
    return {**item, **item['fields']} if isinstance(item.get('fields'), dict) else item


def _inquiry_source_view(item: dict, message: dict, result: dict) -> dict:
    """来源和发起方只取自该笔询价，不将当前发言人当作所有询价的发起方。"""
    created = item.get('created_message_id') or ''
    updated = item.get('updated_message_id') or ''
    mid = str(message.get('message_id') or '')
    message_ids = [created, item.get('source_message_id'), *(item.get('source_message_ids') or [])]
    quote_ids = list(item.get('related_quote_ids') or [])
    for proof in (item.get('field_sources') or {}).values():
        if isinstance(proof, dict):
            message_ids.extend(proof.get('message_ids') or [])
            quote_ids.append(proof.get('quote_id'))
    message_ids.append(updated)
    sources = (result.get('state') or {}).get('sources') or {}
    origin = sources.get(str(created)) or {}
    direction = item.get('message_direction') or origin.get('message_direction') or ''
    if isinstance(item.get('created_by_our'), bool):
        direction = 'sent' if item['created_by_our'] else 'received'
    elif not direction and mid and str(created) == mid:
        direction = message.get('message_direction') or ''
    return {
        'created_message_id': created,
        'updated_message_id': updated,
        'source_message_ids': list(dict.fromkeys(str(v) for v in message_ids if v)),
        'related_quote_ids': list(dict.fromkeys(str(v) for v in quote_ids if v)),
        'quote_id': item.get('quote_id') or '',
        'business_quote_id': item.get('business_quote_id') or '',
        'message_direction': direction,
        'role_label': item.get('role_label') or {'sent': '我方', 'received': '对手方'}.get(direction, ''),
        'is_current_turn': inquiry_turn_status(item, result, mid) is True,
    }


def _format_spot_inquiry_summary(inq_obj: dict) -> dict:
    ff = _inquiry_view_fields(inq_obj)
    our_dir = ff.get('our_direction') or ''
    our_dir_cn = {'bid': '我方买入 (收券 / Bid)', 'ofr': '我方卖出 (出券 / Ofr)'}.get(our_dir, '')
    bid_y, bid_v = ff.get('bid_yield_pct'), ff.get('bid_volume_wan')
    ofr_y, ofr_v = ff.get('ofr_yield_pct'), ff.get('ofr_volume_wan')
    if our_dir in ('bid', 'ofr'):
        bid_prefix, ofr_prefix = ('', 'counter_') if our_dir == 'bid' else ('counter_', '')
        bid_y = bid_y if bid_y is not None else ff.get(bid_prefix + 'yield_pct')
        bid_v = bid_v if bid_v is not None else ff.get(bid_prefix + 'volume_wan')
        ofr_y = ofr_y if ofr_y is not None else ff.get(ofr_prefix + 'yield_pct')
        ofr_v = ofr_v if ofr_v is not None else ff.get(ofr_prefix + 'volume_wan')
    highlight_side = ff.get('highlighted_target_side') or {'bid': 'ofr', 'ofr': 'bid'}.get(our_dir, '')
    highlight_yield = ff.get('highlighted_target_yield_pct')
    if highlight_yield is None:
        highlight_yield = {'bid': bid_y, 'ofr': ofr_y}.get(highlight_side)
    highlight_note = ''
    if our_dir == 'bid':
        if ofr_y is not None and bid_y is not None and bid_y != ofr_y:
            highlight_note = f'我方收券（实际 Bid {bid_y}%），重点标识所询对手 Ofr {ofr_y}%'
        elif ofr_y is not None:
            highlight_note = f'我方收券，重点标识所询目标 Ofr {ofr_y}%'
        elif bid_y is not None:
            highlight_note = f'我方收券（意向 Bid {bid_y}%），等待对手报出目标 Ofr'
    elif our_dir == 'ofr':
        if bid_y is not None and ofr_y is not None and bid_y != ofr_y:
            highlight_note = f'我方出券（实际 Ofr {ofr_y}%），重点标识所询对手 Bid {bid_y}%'
        elif bid_y is not None:
            highlight_note = f'我方出券，重点标识所询目标 Bid {bid_y}%'
        elif ofr_y is not None:
            highlight_note = f'我方出券（意向 Ofr {ofr_y}%），等待对手报出目标 Bid'
    return {
        'inquiry_id': inq_obj.get('inquiry_id') or '',
        'parent_fuzzy_inquiry_id': inq_obj.get('parent_fuzzy_inquiry_id') or ff.get('parent_fuzzy_inquiry_id') or '',
        'inquiry_status': inq_obj.get('status') or '',
        'bond_code': ff.get('bond_code') or '',
        'market': ff.get('market') or '',
        'bond_name': ff.get('bond_name') or ff.get('symbol') or '',
        'our_direction': our_dir,
        'our_direction_cn': our_dir_cn,
        'bid_yield_pct': bid_y,
        'bid_volume_wan': bid_v,
        'ofr_yield_pct': ofr_y,
        'ofr_volume_wan': ofr_v,
        'highlighted_target_side': highlight_side,
        'highlighted_target_yield_pct': highlight_yield,
        'highlighted_note_cn': highlight_note,
        'our_account_raw': ff.get('our_account_raw') or '',
        'settlement_raw': ff.get('settlement_raw') or '',
        'exercise_flag': ff.get('exercise_flag') or '',
        'delivery_date': ff.get('delivery_date') or '',
        'delivery_date_cn': ff.get('delivery_date_cn') or '',
        'delivery_date_full_cn': ff.get('delivery_date_full_cn') or '',
    }


def _format_spot_deal_info(
    deal_obj: dict,
    message: dict,
    *,
    es_entities: dict | None = None,
) -> dict:
    df = deal_obj.get('fields') if isinstance(deal_obj.get('fields'), dict) else {}
    stage_code = deal_obj.get('confirmation_stage') or df.get('confirmation_stage') or 'broker_ticket'
    ex_flag = df.get('exercise_flag') or df.get('exercise_type')
    eff_dir = df.get('our_direction') or None
    b_code = df.get('bond_code') or ''
    b_mkt = df.get('market') or ''
    sec_id = df.get('security_id') or (f'{b_code}.{b_mkt}' if (b_code and b_mkt and '.' not in str(b_code)) else b_code)
    p_type = str(df.get('price_type') or (
        '3' if df.get('yield_pct') is not None else '1' if df.get('net_price') is not None else
        '2' if df.get('full_price') is not None else ''
    ))
    y_pct = df.get('yield_pct')
    n_prc = df.get('net_price')
    f_prc = df.get('full_price')
    if p_type == '1' and (n_prc is not None or df.get('price_str')):
        price_display = f"{df.get('price_str') or n_prc}净价"
    elif p_type == '2' and (f_prc is not None or df.get('price_str')):
        price_display = f"{df.get('price_str') or f_prc}全价"
    elif p_type == '4' and df.get('price_str'):
        price_display = f"{df.get('price_str')}利差"
    elif y_pct is not None or df.get('price_str'):
        price_display = f"{df.get('price_str') or y_pct}%"
    elif n_prc is not None:
        price_display = f'{n_prc}净价'
    else:
        price_display = '—'

    # 报文的收益率类型可按协议默认到期。交易明细只显示本笔已有的行权证据。
    is_ex = {'行权': True, '到期': False}.get(ex_flag, df.get('is_exercise'))
    y_type = df.get('yield_type') or {True: 'EXERCISE', False: 'MATURITY'}.get(is_ex, '')
    cp_raw = df.get('counterparty_name') or (
        df.get('counter_party_name') if not df.get('counterparty_account_raw') else ''
    ) or message.get('counterparty_name') or '待成交单确认'
    if broker_label_id(cp_raw):
        cp_raw = '待成交单确认'

    cp_ent = None
    for it in ((es_entities or {}).get('items') or []):
        if (slot_entity_matches('counterparty_institution', it)
                and it.get('role_code') == 'counterparty_institution' and it.get('match_status') == 'matched'):
            if cp_raw and cp_raw in (it.get('short_name'), it.get('full_name'), it.get('raw_mention'), it.get('text')):
                cp_ent = it
                break

    return {
        'deal_id': deal_obj.get('deal_id') or '',
        'agreement_no': df.get('agreement_no') or '',
        'version': deal_obj.get('version'),
        'status': deal_obj.get('status'),
        'our_account_raw': df.get('our_account_raw') or '',
        'counterparty_account_raw': df.get('counterparty_account_raw') or '',
        'buyer_raw': df.get('buyer_raw') or '',
        'seller_raw': df.get('seller_raw') or '',
        'inquiry_id': deal_obj.get('inquiry_id') or '',
        'confirmation_stage': stage_code,
        'confirmation_stage_cn': DEAL_STAGE_LABELS_CN.get(stage_code, stage_code),
        'security_id': sec_id or '',
        'bond_code': b_code,
        'market': b_mkt,
        'bond_name': df.get('symbol') or df.get('bond_name') or '',
        'yield_pct': y_pct,
        'net_price': n_prc,
        'full_price': f_prc,
        'price_type': p_type,
        'price_display': price_display,
        'yield_type': y_type,
        'volume_wan': df.get('volume_wan'),
        'broker_raw': df.get('broker_raw') or '',
        'broker_name': broker_name(df, deal_obj.get('evidence_text'), message.get('raw_text')),
        'risk_flags_text': bond_risk_text((es_entities or {}).get('risk_flags') or [], deal_obj.get('deal_id') or 'deal-1'),
        'remaining_tenor': df.get('tenor_raw') or '未注明',
        'exercise_flag': ex_flag or {True: '行权', False: '到期'}.get(is_ex, ''),
        'is_exercise': is_ex,
        'is_exercise_cn': {True: '行权 (EXERCISE)', False: '到期 (MATURITY)'}.get(is_ex, '未注明'),
        'our_direction': eff_dir,
        'our_direction_cn': {'bid': '我方买入 (收券 / Bid)', 'ofr': '我方卖出 (出券 / Ofr)'}.get(eff_dir, '方向待核'),
        'side_code': df.get('side_code') or {'bid': '1', 'ofr': '2'}.get(eff_dir, ''),
        'party_name': df.get('party_name') or '',
        'counterparty': cp_raw,
        'counterparty_entity': cp_ent,
        'clearing_time': df.get('clearing_time') or df.get('settlement_raw') or '未注明',
        'settl_type': df.get('settl_type') or '',
        'settl_date': df.get('settl_date') or '',
        'trade_date': df.get('trade_date') or '',
        'delivery_date': df.get('delivery_date') or '',
        'delivery_date_cn': df.get('delivery_date_cn') or '',
        'delivery_date_full_cn': df.get('delivery_date_full_cn') or '',
    }


def _inquiry_market_view(fields):
    """原样呈现 Dify 给出的方向依据和行情快照，和双方的协商价量分开。"""
    view = {k: fields[k] for k in (
        'our_direction_source', 'price_reference_message_id', 'counter_market_quote_id', 'counter_market_source_message_id',
        'counter_market_quote_side', 'counter_market_message_time',
        'counter_market_bid_yield_pct', 'counter_market_bid_volume_wan',
        'counter_market_ofr_yield_pct', 'counter_market_ofr_volume_wan', 'counter_market_prices',
    ) if fields.get(k) is not None}
    if not view.get('counter_market_quote_id'):
        return view
    # 追问通常没有新业务行，仍要能从当前询价看到原盘。不可用议价量填充空的市场量。
    parts = []
    for side, label in (('bid', '市场买盘'), ('ofr', '市场卖盘')):
        leg = (view.get('counter_market_prices') or {}).get(side)
        price = None
        if leg is None:
            rate = view.get(f'counter_market_{side}_yield_pct')
            if rate is not None:
                price = f'{rate}%'
        elif isinstance(leg, dict) and not leg.get('risk') and leg.get('value') is not None:
            kind, value = leg.get('kind'), leg['value']
            price = {'Y': f'{value}%', 'N': f'净价 {value} 元', 'F': f'全价 {value} 元'}.get(kind)
        size = view.get(f'counter_market_{side}_volume_wan')
        if price or size is not None:
            amount = str(size).removesuffix('.0') + ' 万' if size is not None else '—'
            parts.append(f"{label} {price or '—'} / {amount}")
    if parts:
        view['counter_market_text'] = ' · '.join(parts)
    return view


def _ui_entity_summary(entities: dict | None) -> dict:
    """未提供实体识别结果时按原文展示，不把空快照标为本地索引命中。"""
    data = entities or {}
    return {
        'driver': data.get('driver') or ('unknown' if data.get('items') or data.get('slots') else 'raw'),
        'es_index': data.get('es_index', ''),
        'count': data.get('count', 0),
        'counts_by_type': data.get('counts_by_type', {}),
        'slots': data.get('slots', {}),
        'items': data.get('items', []),
        'elapsed_ms': data.get('elapsed_ms', 0.0),
    }


def build_spot_ui_view(message: dict, result: dict, elapsed_ms: float, *, es_entities: dict | None = None) -> dict:
    """构建现券统一结构化展示视图（覆盖询价ID、中文意图、双边价量与我方询价方向目标高亮、成交五要素、批量报价明细）。"""
    analysis = result.get('message_analysis') if isinstance(result.get('message_analysis'), dict) else {}
    intents = result.get('message_intents') or ['CHAT']
    intents_cn = analysis.get('intents_cn') or [SPOT_INTENT_LABELS_CN.get(it, it) for it in intents]
    our_account_hit = ((es_entities or {}).get('slots') or {}).get('our_account')
    lookup = (es_entities or {}).get('bond_lookup') or {}

    def _display_record(record: dict) -> dict:
        fields = record.get('fields') or record
        hit = bound_bond_entity(fields, lookup)
        if hit is None:
            return record
        # DSL 和独立解析服务共用页面，仅在展示副本中补缺，不覆盖原始结果或历史状态。
        code, market = bond_code_parts(hit.get('code'))
        return {**record, 'fields': {
            **fields,
            'bond_code': code,
            'market': fields.get('market') or market,
            'bond_name': fields.get('bond_name') or hit.get('short_name') or hit.get('full_name') or '',
        }}

    q_list = [_display_record(q) for q in (result.get('quote_results') or []) if isinstance(q, dict)]
    fz_list = [f for f in (result.get('fuzzy_inquiry_results') or []) if isinstance(f, dict)]
    dl_list = [_display_record(d) for d in (result.get('deal_results') or []) if isinstance(d, dict)]
    all_inqs = merge_inquiry_results(result.get('current_results'), result.get('final_results'))
    all_inqs = {key: _display_record(inq) for key, inq in all_inqs.items()}

    primary_intent_cn = analysis.get('primary_intent_cn') or (intents_cn[0] if intents_cn else '日常沟通')
    mentions = [m for m in analysis.get('bond_mentions') or () if isinstance(m, dict)]
    quote_scope = analysis.get('quote_scope') or ''
    if analysis.get('ignored_reason'):
        primary_intent_cn = '已忽略'
    if not quote_scope and q_list and (is_market_quote_intent(intents, analysis.get('target_inquiry_ids'), dl_list)
                   or (len(q_list) >= 2 and 'NEW_QUOTE' in intents)):
        primary_intent_cn = f'批量报价 ({len(q_list)}条)' if len(q_list) > 1 else '单券报价'

    focus_inq = None
    for tid in (analysis.get('target_inquiry_ids') or []):
        if tid in all_inqs:
            focus_inq = all_inqs[tid]
            break
    focus_fz = fz_list[0] if fz_list else None
    if focus_fz is None and analysis.get('target_fuzzy_inquiry_ids'):
        fid0 = analysis['target_fuzzy_inquiry_ids'][0]
        state_obj = result.get('state') if isinstance(result.get('state'), dict) else {}
        focus_fz = next((f for f in (state_obj.get('fuzzy_inquiries') or []) if isinstance(f, dict) and f.get('fuzzy_inquiry_id') == fid0), None)

    focus_deal = dl_list[-1] if dl_list else None

    inquiry_id = ''
    parent_fuzzy_id = ''
    bond_code = ''
    market = ''
    bond_name = ''
    our_dir = ''
    our_dir_cn = ''
    bid_y, bid_v = None, None
    ofr_y, ofr_v = None, None
    highlight_side = ''
    highlight_yield = None
    highlight_note = ''
    inquiry_status = ''
    our_account = ''
    settlement_raw = ''
    exercise_flag = ''
    delivery_date = ''
    delivery_date_cn = ''
    delivery_date_full_cn = ''

    if focus_inq is not None:
        inq_sum = _format_spot_inquiry_summary(focus_inq)
        inquiry_id = inq_sum['inquiry_id']
        parent_fuzzy_id = inq_sum['parent_fuzzy_inquiry_id']
        bond_code = inq_sum['bond_code']
        market = inq_sum['market']
        bond_name = inq_sum['bond_name']
        our_dir = inq_sum['our_direction']
        our_dir_cn = inq_sum['our_direction_cn']
        bid_y = inq_sum['bid_yield_pct']
        bid_v = inq_sum['bid_volume_wan']
        ofr_y = inq_sum['ofr_yield_pct']
        ofr_v = inq_sum['ofr_volume_wan']
        highlight_side = inq_sum['highlighted_target_side']
        highlight_yield = inq_sum['highlighted_target_yield_pct']
        highlight_note = inq_sum['highlighted_note_cn']
        inquiry_status = inq_sum['inquiry_status']
        our_account = inq_sum['our_account_raw']
        settlement_raw = inq_sum['settlement_raw']
        exercise_flag = inq_sum['exercise_flag']
        delivery_date = inq_sum['delivery_date']
        delivery_date_cn = inq_sum['delivery_date_cn']
        delivery_date_full_cn = inq_sum['delivery_date_full_cn']
    elif focus_fz is not None and not q_list:
        ff = focus_fz.get('fields') if isinstance(focus_fz.get('fields'), dict) else {}
        inquiry_id = focus_fz.get('fuzzy_inquiry_id') or ''
        bond_name = f"[模糊询盘] 品种: {ff.get('category')}" + (f" ({ff.get('tenor_filter')})" if ff.get('tenor_filter') else '')
        our_dir = ff.get('our_direction') or ''
        our_dir_cn = {'bid': '我方买入 (寻Ofr卖盘)', 'ofr': '我方卖出 (寻Bid买盘)'}.get(our_dir, '方向待核')
        highlight_side = ff.get('seeking_side') or {'bid': 'ofr', 'ofr': 'bid'}.get(our_dir, '')
        highlight_note = f"品种级模糊询盘：正在寻 {ff.get('category')} 类别 {highlight_side.upper()} 候选盘口"
        inquiry_status = focus_fz.get('status') or 'open'
    elif q_list:
        q0 = q_list[0]
        qf = q0.get('fields') if isinstance(q0.get('fields'), dict) else {}
        parent_fuzzy_id = q0.get('parent_fuzzy_inquiry_id') or qf.get('parent_fuzzy_inquiry_id') or ''
        q0_id = q0.get('quote_id') or ''
        qn_id = q_list[-1].get('quote_id') or ''
        if len(q_list) == 1:
            inquiry_id = q0_id
        elif q0_id and qn_id:
            inquiry_id = f'{q0_id}..{qn_id} (共{len(q_list)}条)'
        bond_code = qf.get('bond_code') or ''
        market = qf.get('market') or ''
        bond_name = (qf.get('bond_name') or '') if len(q_list) == 1 else f"{qf.get('bond_name') or qf.get('bond_code') or ''} 等 {len(q_list)} 只现券"
        bid_y = qf.get('bid_yield_pct')
        bid_v = qf.get('bid_volume_wan')
        ofr_y = qf.get('ofr_yield_pct')
        ofr_v = qf.get('ofr_volume_wan')
        settlement_raw = qf.get('settlement_raw') or ''
        exercise_flag = qf.get('exercise_flag') or ''
        delivery_date = qf.get('delivery_date') or ''
        delivery_date_cn = qf.get('delivery_date_cn') or ''
        delivery_date_full_cn = qf.get('delivery_date_full_cn') or ''
        q_side = qf.get('quote_side') or ''
        if parent_fuzzy_id and focus_fz:
            fzf = focus_fz.get('fields') if isinstance(focus_fz.get('fields'), dict) else {}
            our_dir = fzf.get('our_direction') or ''
            our_dir_cn = {'bid': '候选卖盘 (响应我方收券询盘)', 'ofr': '候选买盘 (响应我方出券询盘)'}.get(our_dir, '方向待核')
            highlight_side = {'bid': 'ofr', 'ofr': 'bid'}.get(our_dir, '')
            highlight_yield = {'ofr': ofr_y, 'bid': bid_y}.get(highlight_side)
            highlight_note = f'响应模糊询盘 {parent_fuzzy_id} 的候选报价'
        else:
            our_dir_cn = '对手双边盘口' if q_side == 'bilateral' else (f'对手单边 {q_side.upper()} 盘口' if q_side else '私域行情报价')
        inquiry_status = 'candidate_quote' if parent_fuzzy_id else 'quote_only'
    elif focus_deal is not None:
        df = focus_deal.get('fields') if isinstance(focus_deal.get('fields'), dict) else {}
        inquiry_id = focus_deal.get('inquiry_id') or focus_deal.get('deal_id') or ''
        bond_code = df.get('bond_code') or ''
        market = df.get('market') or ''
        bond_name = df.get('bond_name') or ''
        our_dir = df.get('our_direction') or ''
        our_dir_cn = {'bid': '我方买入 (收券 / Bid)', 'ofr': '我方卖出 (出券 / Ofr)'}.get(our_dir, '方向待核')
        # 成交价不能镜像为两边的盘口。对手侧只沿用关联询价中的真实对手报盘。
        parent = all_inqs.get(focus_deal.get('inquiry_id'))
        parent_view = _format_spot_inquiry_summary(parent) if parent else {}
        if our_dir == 'bid':
            bid_y, bid_v = df.get('yield_pct'), df.get('volume_wan')
            ofr_y, ofr_v = parent_view.get('ofr_yield_pct'), parent_view.get('ofr_volume_wan')
        elif our_dir == 'ofr':
            ofr_y, ofr_v = df.get('yield_pct'), df.get('volume_wan')
            bid_y, bid_v = parent_view.get('bid_yield_pct'), parent_view.get('bid_volume_wan')
        inquiry_status = 'filled'
        settlement_raw = df.get('settlement_raw') or df.get('clearing_time') or ''
        exercise_flag = df.get('exercise_flag') or ''
        delivery_date = df.get('delivery_date') or ''
        delivery_date_cn = df.get('delivery_date_cn') or ''
        delivery_date_full_cn = df.get('delivery_date_full_cn') or ''
    elif mentions:
        first = mentions[0]
        bond_code = first.get('bond_code') or ''
        market = first.get('market') or ''
        bond_name = first.get('bond_name') or ''
        if len(mentions) > 1:
            bond_name = f'{bond_name or bond_code} 等 {len(mentions)} 只现券'

    is_deal = bool(dl_list)
    is_match_pending = (not is_deal) and (inquiry_status == 'matched' or 'MATCH_CONFIRM' in intents)
    deal_list_view = [
        _format_spot_deal_info(
            d_item,
            message,
            es_entities=es_entities,
        )
        for d_item in dl_list
    ]
    by_deal = {row['deal_id']: row.get('risk_flags_text') for row in result.get('business_rows') or []
               if row.get('deal_id') and row.get('intent_category') == '成交'}
    for item in deal_list_view:
        if by_deal.get(item['deal_id']):
            item['risk_flags_text'] = by_deal[item['deal_id']]
    deal_info = deal_list_view[-1] if deal_list_view else None
    revisions = analysis.get('deal_revisions') or []
    revised_ids = {r.get('deal_id') for r in revisions}
    revision_label = ''
    if revisions and all(d.get('deal_id') in revised_ids for d in dl_list):
        revision_label = ('已确认原成交修改' if all(r.get('status') == 'confirmed' for r in revisions)
                          else '已修改原成交')
    receipts = analysis.get('receipt_confirmations') or []
    if receipts and not revisions and not dl_list:
        revision_label = '已核对原成交'

    batch_quotes_view = []
    for idx, q in enumerate(q_list, 1):
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else {}
        q_code = qf.get('bond_code') or ''
        q_mkt = qf.get('market') or ''
        q_sec_id = qf.get('security_id') or (f'{q_code}.{q_mkt}' if (q_code and q_mkt and '.' not in str(q_code)) else q_code)
        batch_quotes_view.append(
            {
                'item_no': idx,
                'quote_id': q.get('quote_id') or '',
                'parent_fuzzy_inquiry_id': q.get('parent_fuzzy_inquiry_id') or '',
                'security_id': q_sec_id or '',
                'bond_code': q_code,
                'market': q_mkt,
                'bond_name': qf.get('symbol') or qf.get('bond_name') or '',
                'tenor_raw': qf.get('tenor_raw') or '',
                'exercise_flag': qf.get('exercise_flag') or '',
                'yield_type': qf.get('yield_type') or '',
                'price_type': qf.get('price_type') if qf.get('market_prices') else (qf.get('price_type') or '3'),
                'market_prices': qf.get('market_prices') or {},
                'net_price': qf.get('net_price'),
                'full_price': qf.get('full_price'),
                'bid_price_yuan': qf.get('bid_price_yuan'),
                'ofr_price_yuan': qf.get('ofr_price_yuan'),
                'rating_raw': qf.get('rating_raw') or '',
                'quote_side': qf.get('quote_side') or '',
                'bid_yield_pct': qf.get('bid_yield_pct'),
                'bid_volume_wan': qf.get('bid_volume_wan'),
                'ofr_yield_pct': qf.get('ofr_yield_pct'),
                'ofr_volume_wan': qf.get('ofr_volume_wan'),
                'bargain_flag': qf.get('bargain_flag', '0'),
                'bid_bargain_flag': qf.get('bid_bargain_flag', '0'),
                'ofr_bargain_flag': qf.get('ofr_bargain_flag', '0'),
                'quote_divided_flag': qf.get('quote_divided_flag', 'N'),
                'bid_quote_divided_flag': qf.get('bid_quote_divided_flag', 'N'),
                'ofr_quote_divided_flag': qf.get('ofr_quote_divided_flag', 'N'),
                'oco_flag': qf.get('oco_flag', '0'),
                'private_quote': qf.get('private_quote', 'N'),
                'on_behalf_of_comp_id': qf.get('on_behalf_of_comp_id', ''),
                'valuation_cnbd': qf.get('valuation_cnbd'),
                'coupon_pct': qf.get('coupon_pct'),
                'discount_pct': qf.get('discount_pct'),
                'eligibility': qf.get('eligibility') or '',
                'broker_raw': qf.get('broker_raw') or '',
                'broker_name': broker_name(qf, q.get('evidence_text'), message.get('raw_text')),
                'risk_flags_text': bond_risk_text((es_entities or {}).get('risk_flags') or [], q.get('quote_id') or f'sq-{idx}'),
                'settlement_raw': qf.get('settlement_raw') or '',
                'clear_speed': qf.get('clear_speed') or '',
                'settl_type': qf.get('settl_type') or '',
                'settl_date': qf.get('settl_date') or '',
                'delivery_date': qf.get('delivery_date') or '',
                'delivery_date_cn': qf.get('delivery_date_cn') or '',
                'delivery_date_full_cn': qf.get('delivery_date_full_cn') or '',
            }
        )

    active_inquiries_view = []
    for inq in all_inqs.values():
        inf = _inquiry_view_fields(inq)
        i_code = inf.get('bond_code') or ''
        i_mkt = inf.get('market') or ''
        i_sec_id = inf.get('security_id') or (f'{i_code}.{i_mkt}' if (i_code and i_mkt and '.' not in str(i_code)) else i_code)
        active_inquiries_view.append({
            **_format_spot_inquiry_summary(inq),
            **_inquiry_market_view(inf),
            **_inquiry_source_view(inq, message, result),
            'status': inq.get('status') or '',
            'version': inq.get('version', 1),
            'security_id': i_sec_id or '',
            'bond_name': inf.get('symbol') or inf.get('bond_name') or '',
            'tenor_raw': inf.get('tenor_raw') or inf.get('remaining_tenor') or '',
            'side_code': inf.get('side_code') or '',
            'price_type': inf.get('price_type') or '3',
            'our_price_str': inf.get('our_price_str') or '',
            'net_price': inf.get('net_price'),
            'full_price': inf.get('full_price'),
            'counter_net_price': inf.get('counter_net_price'),
            'counter_full_price': inf.get('counter_full_price'),
            'our_price_form': inf.get('our_price_form') or '',
            'counter_price_form': inf.get('counter_price_form') or '',
            'yield_type': inf.get('yield_type') or '',
            'bargain_flag': inf.get('bargain_flag', '0'),
            'quote_divided_flag': inf.get('quote_divided_flag', 'N'),
            'oco_flag': inf.get('oco_flag', '0'),
            'private_quote': inf.get('private_quote', 'N'),
            'on_behalf_of_comp_id': inf.get('on_behalf_of_comp_id', ''),
            'broker_name': broker_name(inf, inq.get('evidence_text')),
            'risk_flags_text': bond_risk_text((es_entities or {}).get('risk_flags') or [], inq.get('inquiry_id') or ''),
            'filled_volume_wan': inf.get('filled_volume_wan'),
            'remaining_volume_wan': inf.get('remaining_volume_wan'),
            'counterparty_account_raw': inf.get('counterparty_account_raw') or '',
            'counterparty_institution_raw': inf.get('counterparty_institution_raw') or '',
            'clear_speed': inf.get('clear_speed') or '',
            'settl_type': inf.get('settl_type') or '',
            'settl_date': inf.get('settl_date') or '',
        })

    # 提取本条消息涉及的所有债券上下文标签（供前端像 xunjia-agent Monitor 屏一样做消息气泡识券标签与点击聚焦过滤）
    msg_bond_contexts = []
    seen_bkeys: set[str] = set()

    def _add_bctx(sec_id_v: str, code_v: str, name_v: str, kind_v: str, ref_id: str = '') -> None:
        bkey = (sec_id_v or code_v or name_v or '').strip()
        if not bkey or bkey in seen_bkeys:
            return
        seen_bkeys.add(bkey)
        msg_bond_contexts.append({
            'bond_key': bkey,
            'security_id': sec_id_v,
            'bond_code': code_v,
            'bond_name': name_v or sec_id_v or code_v,
            'kind': kind_v,
            'ref_id': ref_id,
        })

    for d_it in deal_list_view:
        _add_bctx(d_it.get('security_id') or '', d_it.get('bond_code') or '', d_it.get('bond_name') or '', 'deal', d_it.get('deal_id') or '')
    for tid in (analysis.get('target_inquiry_ids') or []):
        if tid in all_inqs:
            inf_t = _inquiry_view_fields(all_inqs[tid])
            c_t = inf_t.get('bond_code') or ''
            m_t = inf_t.get('market') or ''
            s_t = inf_t.get('security_id') or (f'{c_t}.{m_t}' if (c_t and m_t and '.' not in str(c_t)) else c_t)
            _add_bctx(s_t, c_t, inf_t.get('symbol') or inf_t.get('bond_name') or '', 'inquiry', str(tid))
    for q_it in batch_quotes_view:
        _add_bctx(q_it.get('security_id') or '', q_it.get('bond_code') or '', q_it.get('bond_name') or '', 'quote', q_it.get('quote_id') or '')
    for mentioned in mentions:
        code = mentioned.get('bond_code') or ''
        market_name = mentioned.get('market') or ''
        sid = f'{code}.{market_name}' if code and market_name and '.' not in code else code
        _add_bctx(sid, code, mentioned.get('bond_name') or '', 'bond')

    send_time_ms = int(message.get('send_time_ms') or format_epoch_ms(message.get('message_time')))

    return {
        'domain': 'spot_bond',
        'message_id': message.get('message_id') or '',
        'message_time': message.get('message_time') or '',
        'send_time_ms': send_time_ms,
        'conversation_id': message.get('conversation_id') or '',
        'message_direction': message.get('message_direction') or 'sent',
        'role_label': '我方' if message.get('message_direction') != 'received' else '对手方',
        'sender_name': message.get('sender_name') or '',
        'counterparty_name': message.get('counterparty_name') or '',
        'raw_text': message.get('raw_text') or '',
        'elapsed_ms': round(elapsed_ms, 2),
        'processing_status': result.get('processing_status', 'ok'),
        'inquiry_id': inquiry_id,
        'parent_fuzzy_inquiry_id': parent_fuzzy_id,
        **_inquiry_market_view(_inquiry_view_fields(focus_inq) if focus_inq else {}),
        'intent_codes': intents,
        'intent_cn': '已忽略' if analysis.get('ignored_reason') else ' / '.join(dict.fromkeys(intents_cn)),
        'primary_intent_cn': primary_intent_cn,
        'attribution_level': analysis.get('attribution_level') or 'NONE',
        'attribution_reason': analysis.get('attribution_reason') or '',
        'bond_code': bond_code,
        'market': market,
        'bond_name': bond_name,
        'our_direction': our_dir,
        'our_direction_cn': our_dir_cn,
        'bid_yield_pct': bid_y,
        'bid_volume_wan': bid_v,
        'ofr_yield_pct': ofr_y,
        'ofr_volume_wan': ofr_v,
        'highlighted_target_side': highlight_side,
        'highlighted_target_yield_pct': highlight_yield,
        'highlighted_note_cn': highlight_note,
        'inquiry_status': inquiry_status,
        'our_account_raw': our_account,
        'settlement_raw': settlement_raw,
        'exercise_flag': exercise_flag,
        'delivery_date': delivery_date,
        'delivery_date_cn': delivery_date_cn,
        'delivery_date_full_cn': delivery_date_full_cn,
        'is_deal': is_deal,
        'is_match_pending': is_match_pending,
        'deal_info': deal_info,
        'deal_list': deal_list_view,
        'message_bond_contexts': msg_bond_contexts,
        'shorthands': analysis.get('shorthand_recognitions') or [],
        'ignored_reason': analysis.get('ignored_reason') or '',
        'quote_scope': quote_scope,
        'deal_revisions': revisions,
        'deal_revision_label': revision_label,
        'receipt_confirmations': receipts,
        'deal_product_question': analysis.get('deal_product_question'),
        'amendments': result.get('amendment_results') or [],
        'batch_quotes': [
            {
                **bq,
                'es_entity': bound_bond_entity(bq, lookup),
            }
            for bq in batch_quotes_view
        ],
        'active_inquiries': active_inquiries_view,
        'es_entities': _ui_entity_summary(es_entities),
        'focus_bond_entity': ((es_entities or {}).get('slots') or {}).get('focus_bond'),
        'our_account_entity': (our_account_hit if slot_entity_matches('our_account', our_account_hit) else None),
    }


def _money_direction(fields: dict) -> tuple[str, str, str]:
    direction = fields.get('funding_direction') or ''
    repo = fields.get('huaxia_repo_direction') or {'借': '正回购', '出': '逆回购'}.get(direction, '')
    label = {'借': '本方融入资金 / 借', '出': '本方融出资金 / 出'}.get(direction, '')
    return direction, repo, f'{repo}（{label}）' if repo and label else label


def _money_party_entities(fields, entities, *, standalone=False):
    """多单时只按本行事实匹配。独立验券可能只有识别出的三方槽位。"""
    bindings = {}
    entities = entities or {}
    for role in ('our_account', 'counterparty_account', 'counterparty_institution'):
        raw = fields.get(role + '_raw')
        hit = account_binding(entities, role, raw)
        if not hit:
            candidate = (entities.get('slots') or {}).get(role) or entities.get(role + '_entity')
            # 仅供展示的待复核候选可保留其状态和代码，不能用于确认账户。
            if slot_entity_matches(role, candidate) and ((standalone and not raw) or (raw and raw in (
                candidate.get('raw_mention'), candidate.get('text'), candidate.get('matched_value'),
                candidate.get('full_name'), candidate.get('short_name'),
            ))):
                hit = candidate
        bindings[role + '_entity'] = hit or None
    return bindings


def _restore_money_prices(state: dict, turns: list[dict]) -> dict:
    """会话首次从库加载时，仅使用同一业务日已保存的询价版本和来源恢复显示值。"""
    memory = {}
    seen = set(state.get('seen_message_ids') or [])
    if not seen or not state.get('inquiries'):
        return memory
    sources = dict(state.get('sources') or {})
    scope = {key: state.get(key) for key in ('business_date', 'conversation_id', 'source_account_id', 'quotes')}
    for turn in turns:
        msg = turn.get('message') or {}
        mid = msg.get('message_id')
        if mid not in seen or msg.get('conversation_id') != state.get('conversation_id'):
            continue
        sources.setdefault(mid, msg)
        result = turn.get('engine_result') or {}
        if not (result.get('current_results') or result.get('final_results')):
            continue
        saved = {key: result.get(key) for key in (
            'current_results', 'final_results', 'deal_results', 'message_intents', 'changes',
            'amendment_results', 'processing_status', 'privacy_filtered',
        )}
        saved['state'] = {**scope, 'sources': sources}
        project_money_rows(msg, saved, price_memory=memory)
    return memory


def build_money_ui_view(message: dict, result: dict, elapsed_ms: float, *, es_entities: dict | None = None,
                        sequence=None, business_rows=None, price_memory=None, original_text=None) -> dict:
    """构建资金（Money Market）专属原生结构化展示视图（严格对齐 `dify/huaxia-context.yml` 输出契约，不含现券三路接口字段）。"""
    analysis = result.get('message_analysis') or {}
    changes = result.get('changes') or []
    turn_inqs = merge_inquiry_results(result.get('current_results'), result.get('final_results'))
    state_inqs = merge_inquiry_results((result.get('state') or {}).get('inquiries'))
    quotes = result.get('quote_results') or []
    current_mid = message.get('message_id')
    this_turn = collateral_turn_records(result, current_mid)
    # money_rows 使用本轮证据。历史卡片保留整单及已核实的原始关联，不把它写成本轮变更；
    # 同一验券消息/相同券列表在 collateral_results 与 this_turn 间严格去重。
    def _col_bond_sig(col_rec: dict) -> tuple:
        sig = []
        for raw_b in col_rec.get('bond_items') or []:
            if not isinstance(raw_b, dict):
                continue
            b_disp = displayed_bond(col_rec, raw_b, message)
            c_val, m_val = bond_code_parts(b_disp.get('bond_code'), b_disp.get('market'))
            nm = str(b_disp.get('bond_name_raw') or b_disp.get('bond_name') or '').strip()
            disc = b_disp.get('discount_raw') or b_disp.get('reported_discount_raw') or ''
            elig = b_disp.get('eligibility') or b_disp.get('reported_eligibility') or ''
            sig.append((c_val, m_val, nm, str(disc), str(elig)))
        return tuple(sig)

    def _col_sources(col_rec: dict) -> set[str]:
        srcs = set()
        if col_rec.get('source_message_id'):
            srcs.add(str(col_rec['source_message_id']))
        for sm in col_rec.get('source_message_ids') or ():
            if sm:
                srcs.add(str(sm))
        return srcs

    collaterals = []
    seen_col_ids: set[str] = set()
    seen_col_sigs: set[tuple] = set()
    for c in result.get('collateral_results') or []:
        if not isinstance(c, dict) or c.get('diagnostic_only'):
            continue
        rid = str(c.get('record_id') or c.get('collateral_id') or '').strip()
        if rid:
            if rid in seen_col_ids:
                continue
            seen_col_ids.add(rid)
        bsig = _col_bond_sig(c)
        c_srcs = _col_sources(c)
        if not rid and bsig:
            key = (frozenset(c_srcs) if c_srcs else frozenset((str(current_mid or ''),)), bsig)
            if key in seen_col_sigs:
                continue
            seen_col_sigs.add(key)
        collaterals.append(c)

    for fact in this_turn:
        if not isinstance(fact, dict) or fact.get('diagnostic_only'):
            continue
        rid = str(fact.get('record_id') or fact.get('collateral_id') or '').strip()
        if rid and rid in seen_col_ids:
            continue
        fact_bsig = _col_bond_sig(fact)
        fact_srcs = _col_sources(fact) or ({str(current_mid)} if current_mid else set())
        dup = False
        for existing in collaterals:
            ex_srcs = _col_sources(existing)
            same_msg = bool(
                (current_mid and str(current_mid) in ex_srcs)
                or (fact_srcs and ex_srcs and fact_srcs <= ex_srcs)
            )
            if not same_msg:
                continue
            ex_bsig = _col_bond_sig(existing)
            if ex_bsig == fact_bsig:
                dup = True
                break
            if fact_bsig and ex_bsig:
                fact_id_set = {(x[0], x[2]) for x in fact_bsig}
                ex_id_set = {(x[0], x[2]) for x in ex_bsig}
                ex_rid = str(existing.get('record_id') or existing.get('collateral_id') or '').strip()
                if fact_id_set == ex_id_set and (not rid or rid == ex_rid):
                    dup = True
                    break
        if dup:
            continue
        if rid:
            seen_col_ids.add(rid)
        collaterals.append(fact)
    if analysis.get('observation_only'):
        turn_inqs = {}
        state_inqs = {}
        collaterals = []
    amendments = result.get('amendment_results') or []

    raw_intents = list(result.get('message_intents') or [])
    if analysis.get('intent') and str(analysis['intent']).upper() not in {str(x).upper() for x in raw_intents}:
        raw_intents.insert(0, str(analysis['intent']).upper())
    for ch in changes:
        ev_t = str(ch.get('event_type') or '').upper()
        if ev_t and ev_t != 'NOOP' and ev_t not in {str(x).upper() for x in raw_intents}:
            raw_intents.append(ev_t)
    if not raw_intents:
        raw_intents = ['CHAT']
    if len(raw_intents) > 1:
        filtered = [it for it in raw_intents if str(it).upper() not in ('OTHER', 'NOOP')]
        if filtered:
            raw_intents = filtered

    intents_cn = list(
        dict.fromkeys(MONEY_INTENT_LABELS_CN.get(str(it).upper(), str(it)) for it in raw_intents if str(it).upper() != 'NOOP')
    ) or ['日常沟通']
    projected = isinstance(result.get('money_rows'), list)
    if raw_intents == ['OTHER']:
        if projected:
            intents_cn = list(dict.fromkeys(r['intent'] for r in result['money_rows'] if r.get('intent'))) or intents_cn
        elif this_turn:
            intents_cn = ['质押债券清单']

    # 定位本轮焦点资金询价单（兼容 inquiry_id i-... 与 business_quote_id qi-... 映射）
    focus_inq = None
    target_qid = analysis.get('target_quote_id') or ''
    changed_ids = [c.get('inquiry_id') for c in changes if c.get('inquiry_id')]
    for am_item in amendments:
        if am_item.get('quote_id'):
            changed_ids.append(am_item['quote_id'])
    # 后处理可能只在同一版本的状态里补齐清算、账户和押券条件。保留本轮顺序和显式清空。
    resolved = merge_inquiry_results(state_inqs.values(), turn_inqs.values())
    turn_inqs = {iid: resolved[iid] for iid in turn_inqs}
    inq_pool = [*turn_inqs.values(), *(row for iid, row in state_inqs.items() if iid not in turn_inqs)]
    for cid in ([target_qid] if target_qid else []) + changed_ids:
        hit = next(
            (x for x in inq_pool if cid in (x.get('inquiry_id'), x.get('quote_id'), x.get('business_quote_id'))),
            None,
        )
        if hit is not None:
            focus_inq = hit
            break
    tiered_quotes = len(quotes) > 1 and all(q.get('independent_offer') is True for q in quotes)
    if focus_inq is None and turn_inqs and not analysis.get('collateral_only'):
        # 保留原主卡选择，final 独有项和历史项不能挤掉 current 的最后一项。
        for item in reversed(result.get('current_results') or []):
            if isinstance(item, dict) and (iid := str(item.get('inquiry_id') or '').strip()) in turn_inqs:
                # current_results 也包含本轮未触及的历史询价，不能用其总量覆盖新行情。
                if tiered_quotes and inquiry_turn_status(turn_inqs[iid], result, current_mid) is not True:
                    continue
                focus_inq = turn_inqs[iid]
                break
        if focus_inq is None and not quotes and not collaterals:
            focus_inq = next(reversed(turn_inqs.values()))

    grouped_offers = focus_inq is None and tiered_quotes
    focus_quote = quotes[-1] if (focus_inq is None and quotes) else None
    focus_obj = focus_inq if focus_inq is not None else focus_quote
    ff = _inquiry_view_fields(focus_obj or {})
    if grouped_offers:
        # 多档行情没有单一主报价。主卡仅保留各档共有要素，价量及起量逐档展示。
        offers = [_inquiry_view_fields(q) for q in quotes]
        ff = {k: ff[k] for k in ('funding_direction', 'huaxia_repo_direction', 'collateral_types',
                                 'rating_requirement_raw', 'other_requirements_raw')
              if k in ff and all(other.get(k) == ff[k] for other in offers)}
        ff['tenor_options'] = list(dict.fromkeys(q['tenor'] for q in offers if isinstance(q.get('tenor'), str) and q['tenor']))

    inq_id = ''
    status_code = result.get('processing_status') or 'ok'
    if focus_inq is not None:
        inq_id = focus_inq.get('inquiry_id') or ''
        status_code = focus_inq.get('status') or status_code
    elif focus_quote is not None:
        inq_id = '' if grouped_offers else focus_quote.get('quote_id') or ''
        status_code = 'quote_only'
    elif this_turn:
        c0 = this_turn[-1]
        inq_id = c0.get('collateral_id') or c0.get('record_id') or '验券记录'
        status_code = 'collateral_only'

    fund_dir, hx_dir, repo_dir_cn = _money_direction(ff)

    tenor = ff.get('tenor') or ''
    tenor_options = ff.get('tenor_options') or []
    rate_pct = ff.get('rate_pct')
    amount_wan = ff.get('amount_wan')
    amount_parts = ff.get('amount_parts_wan') or []
    min_ticket_wan = ff.get('min_ticket_wan')
    collateral_types = ff.get('collateral_types') or []
    rating_req = ff.get('rating_requirement_raw') or ''
    pricing_conds = ff.get('pricing_conditions') or []
    tags = ff.get('tags') or []

    raw_text = (message.get('raw_text') or '').strip()
    # 优先读取 Dify 资金工作流产出的 collateral_type_hints（避免宿主 UI 层再跑私有正则）
    if not collateral_types and len(inq_pool) <= 1 and len(quotes) <= 1:
        wf_hints = analysis.get('collateral_type_hints')
        if isinstance(wf_hints, list) and wf_hints:
            collateral_types = list(dict.fromkeys(str(h) for h in wf_hints if h))

    # 格式化会话内全部资金询价单列表（支持双单/多单并行展示）
    money_inquiries_view = []
    for idx, item in enumerate(inq_pool, 1):
        inf = _inquiry_view_fields(item)
        f_dir, h_dir, direction_cn = _money_direction(inf)
        st_c = item.get('status') or 'draft'
        money_inquiries_view.append({
            **_inquiry_source_view(item, message, result),
            **_money_party_entities(inf, es_entities),
            'seq_no': idx,
            'inquiry_id': item.get('inquiry_id') or '',
            'state_only': item.get('inquiry_id') not in turn_inqs,
            'version': item.get('version', 1),
            'status': st_c,
            'status_cn': MONEY_STATUS_LABELS_CN.get(st_c, st_c),
            'inquiry_status': st_c,
            'inquiry_status_cn': MONEY_STATUS_LABELS_CN.get(st_c, st_c),
            'huaxia_repo_direction': h_dir,
            'funding_direction': f_dir,
            'repo_direction_cn': direction_cn,
            'tenor': inf.get('tenor') or '',
            'tenor_options': inf.get('tenor_options') or [],
            'rate_pct': inf.get('rate_pct'),
            'pricing_conditions': inf.get('pricing_conditions') or [],
            'amount_wan': inf.get('amount_wan'),
            'amount_parts_wan': inf.get('amount_parts_wan') or [],
            'min_ticket_wan': inf.get('min_ticket_wan'),
            'collateral_types': inf.get('collateral_types') or [],
            'rating_requirement_raw': inf.get('rating_requirement_raw') or '',
            'settlement_speed': inf.get('settlement_speed') or '',
            'settlement_raw': inf.get('settlement_raw') or '',
            'settlement_base_date': inf.get('settlement_base_date') or '',
            'our_account_raw': inf.get('our_account_raw') or '',
            'counterparty_account_raw': inf.get('counterparty_account_raw') or '',
            'counterparty_institution_raw': inf.get('counterparty_institution_raw') or '',
            'our_trader_raw': inf.get('our_trader_raw') or '',
            'counterparty_trader_raw': inf.get('counterparty_trader_raw') or '',
            'custody_market': inf.get('custody_market') or '',
            'tags': inf.get('tags') or [],
            'other_requirements_raw': inf.get('other_requirements_raw') or '',
            'missing_fields': [MONEY_FIELD_LABELS_CN.get(m, m) for m in (item.get('missing_fields') or [])],
            'issues': item.get('issues') or [],
        })

    # 格式化回购市场报价池
    money_quotes_view = []
    for idx, q in enumerate(quotes, 1):
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        # 独立档只取本档要素，显式留空的金额和押品不得回填外层字段。
        ticket = {}
        if q.get('independent_offer') is True:
            ticket['independent_offer'] = True
            ticket.update({k: qf[k] for k in ('ticket_condition', 'ticket_label', 'max_ticket_exclusive_wan') if k in qf})
        fallback = {} if ticket else q
        q_dir = qf.get('funding_direction') or fallback.get('funding_direction') or ''
        money_quotes_view.append({
            'item_no': idx,
            'quote_id': q.get('quote_id') or f'mq-{idx}',
            **ticket,
            'broker_name': broker_name(qf, q.get('evidence_text'), message.get('raw_text')),
            'funding_direction': q_dir,
            'direction_cn': f"本方可{q_dir}（对手{'出资' if q_dir == '借' else '借资'}）" if q_dir in ('借', '出') else (q_dir or '行情'),
            'tenor': qf.get('tenor') or fallback.get('tenor') or ', '.join(qf.get('tenor_options') or fallback.get('tenor_options') or []),
            'rate_pct': qf.get('rate_pct') if qf.get('rate_pct') is not None else fallback.get('rate_pct'),
            'amount_wan': qf.get('amount_wan') if qf.get('amount_wan') is not None else fallback.get('amount_wan'),
            'min_ticket_wan': qf.get('min_ticket_wan') if qf.get('min_ticket_wan') is not None else fallback.get('min_ticket_wan'),
            'collateral_types': qf.get('collateral_types') or fallback.get('collateral_types') or [],
            'rating_requirement_raw': qf.get('rating_requirement_raw') or fallback.get('rating_requirement_raw') or '',
            'other_requirements_raw': qf.get('other_requirements_raw') or fallback.get('other_requirements_raw') or '',
            'evidence_text': q.get('evidence_text') or '',
        })

    # 格式化验券/对券与质押债券清单（附加模糊匹配的交易对手与本方/对手产品户识别结果）
    focus_entities = _money_party_entities(ff, es_entities, standalone=focus_obj is None)

    projected_inquiries = {}
    for link in result.get('money_row_links') or []:
        if link.get('collateral_id') and link.get('inquiry_id'):
            projected_inquiries.setdefault(link['collateral_id'], set()).add(link['inquiry_id'])
    money_collaterals_view = []
    for c_idx, c_rec in enumerate(collaterals, 1):
        kind_code = c_rec.get('kind') or 'COLLATERAL'
        bonds_out = []
        seen_bonds_in_rec: set[tuple] = set()
        ref = c_rec.get('_ref') or c_rec.get('record_id') or f'collateral-{c_idx}'
        for b_idx, raw_bond in enumerate(c_rec.get('bond_items') or [], 1):
            b = displayed_bond(c_rec, raw_bond, message)
            position = c_rec['_indexes'][b_idx - 1] if c_rec.get('_indexes') else b_idx
            b_es = bound_bond_entity(b, (es_entities or {}).get('bond_lookup') or {})
            b_code_val, b_mkt_val = bond_code_parts(b.get('bond_code') or (b_es or {}).get('code'), b.get('market'))
            if b_es and not b_mkt_val:
                b_mkt_val = bond_code_parts(b_es.get('code'))[1]
            b_name_val = b.get('bond_name_raw') or ((b_es or {}).get('short_name') or '')
            eff_discount_ratio = b.get('discount_ratio')
            if eff_discount_ratio is None:
                eff_discount_ratio = b.get('reported_discount_ratio')
            eff_discount_raw = (
                b.get('discount_raw')
                or b.get('reported_discount_raw')
                or (f"{eff_discount_ratio*100:g}%" if isinstance(eff_discount_ratio, (int, float)) else '')
            )
            b_elig = b.get('eligibility') or '待核验'
            raw_code_val, raw_mkt_val = bond_code_parts(b.get('bond_code'), b.get('market'))
            risk_text = ' / '.join(collateral_warnings(
                c_rec, b, message, (es_entities or {}).get('risk_flags') or [], f'{ref}#{position}'))
            b_rating = b.get('rating') or ''
            b_reason = b.get('reason_raw') or ''
            # 保留不同原始市场（如 882203.IB vs 882203.SH vs 裸 882203）、不同风险标注或不同面额/结论的行，
            # 仅对同记录内完全冗余的重复行去重。
            b_dedup_key = (
                raw_code_val,
                raw_mkt_val,
                b_code_val,
                b_mkt_val,
                b_name_val,
                eff_discount_raw,
                b.get('face_amount_wan'),
                b_elig,
                risk_text,
                b_rating,
                b_reason,
            )
            if b_dedup_key in seen_bonds_in_rec:
                continue
            seen_bonds_in_rec.add(b_dedup_key)
            bonds_out.append({
                'bond_code': b_code_val,
                'market': b_mkt_val,
                'bond_name_raw': b_name_val,
                'risk_flags_text': risk_text,
                'eligibility': b_elig,
                'discount_raw': eff_discount_raw,
                'discount_ratio': eff_discount_ratio,
                'face_amount_wan': b.get('face_amount_wan'),
                'rating': b_rating,
                'reason_raw': b_reason,
                'es_entity': b_es,
            })
        if projected:
            record_id = c_rec.get('record_id') or c_rec.get('collateral_id')
            candidates = projected_inquiries.get(record_id, ())
            linked_id = next(iter(candidates)) if len(candidates) == 1 else c_rec.get('inquiry_id') or ''
        elif c_rec.get('source_message_id') in (None, current_mid):
            linked_id = collateral_inquiry_id(message, result.get('state') or {}, result, c_rec)
        else:
            linked_id = c_rec.get('inquiry_id') or ''
            if resolved.get(linked_id, {}).get('status') in ('cancelled', 'withdrawn'):
                linked_id = ''
        linked = _inquiry_view_fields(resolved.get(linked_id) or {})
        parties = {**linked, **{k: v for k, v in c_rec.items() if v not in (None, '')}}
        borrowing = parties.get('funding_direction') == '借'
        money_collaterals_view.append({
            'inquiry_id': linked_id,
            'record_id': c_rec.get('record_id') or c_rec.get('collateral_id') or '',
            'item_no': c_idx,
            'kind': kind_code,
            'kind_cn': MONEY_INTENT_LABELS_CN.get(kind_code, kind_code),
            'extraction_status': c_rec.get('extraction_status') or 'parsed',
            'tenor': parties.get('tenor') or '',
            'borrower_account_raw': parties.get('borrower_account_raw') or (parties.get('our_account_raw' if borrowing else 'counterparty_account_raw') if parties.get('funding_direction') else '') or '',
            'lender_account_raw': parties.get('lender_account_raw') or (parties.get('counterparty_account_raw' if borrowing else 'our_account_raw') if parties.get('funding_direction') else '') or '',
            'our_account_raw': parties.get('our_account_raw') or '',
            'counterparty_account_raw': parties.get('counterparty_account_raw') or '',
            # 兼容旧券单展示的会话对手名称，但不将联系人作为机构查库或发布。
            'counterparty_institution_raw': parties.get('counterparty_institution_raw') or message_counterparty_org(message) or message.get('counterparty_name') or '',
            'counterparty_institution_from_session': not (parties.get('counterparty_institution_raw') or message_counterparty_org(message)),
            **_money_party_entities(parties, es_entities,
                                    standalone=(bool(linked_id) or len(inq_pool) <= 1) and len(collaterals) == 1),
            'evidence_text': c_rec.get('evidence_text') or '',
            'bond_items': bonds_out,
        })

    # 格式化资金独立成交要素列表（rd-...，附加模糊匹配的交易对手机构与本方/对手产品户识别结果）
    repo_deals_view = []
    all_state_deals = ((result.get('state') or {}).get('deals') or [])
    cur_turn_deals = [d for d in (result.get('deal_results') or []) if isinstance(d, dict)]
    deals_for_view = cur_turn_deals if cur_turn_deals else [d for d in all_state_deals if isinstance(d, dict) and d.get('status') == 'confirmed']
    for d_idx, d_rec in enumerate(deals_for_view, 1):
        df = d_rec.get('fields') or {}
        d_fdir = df.get('funding_direction') or ''
        d_hdir = df.get('huaxia_repo_direction') or ('正回购' if d_fdir == '借' else ('逆回购' if d_fdir == '出' else ''))
        repo_deals_view.append({
            'seq_no': d_idx,
            'deal_id': d_rec.get('deal_id') or '',
            'inquiry_id': d_rec.get('inquiry_id') or '',
            'version': d_rec.get('version', 1),
            'status': d_rec.get('status') or 'confirmed',
            'is_current_turn': d_rec in cur_turn_deals,
            'confirmation_stage': d_rec.get('confirmation_stage') or 'terms_confirmed',
            'huaxia_repo_direction': d_hdir,
            'funding_direction': d_fdir,
            'tenor': df.get('tenor') or '',
            'rate_pct': df.get('rate_pct'),
            'amount_wan': df.get('amount_wan'),
            'settlement_speed': df.get('settlement_speed') or '',
            'settlement_raw': df.get('settlement_raw') or '',
            'settlement_base_date': df.get('settlement_base_date') or '',
            'collateral_summary': df.get('collateral_summary') or '',
            'our_account_raw': df.get('our_account_raw') or '',
            'counterparty_account_raw': df.get('counterparty_account_raw') or '',
            'counterparty_institution_raw': df.get('counterparty_institution_raw') or message_counterparty_org(message),
            **_money_party_entities(df, es_entities),
            'collateral_bond_entities': [
                b['es_entity'] for c in money_collaterals_view
                if c['inquiry_id'] and c['inquiry_id'] == d_rec.get('inquiry_id')
                for b in c['bond_items'] if b.get('es_entity')
            ],
        })

    # 格式化要素修改记录（统一提取新旧值对照）
    money_amendments_view = []
    for am in amendments:
        ops = []
        for op in (am.get('operations') or []):
            fld = op.get('field') or ''
            ops.append({
                'field': fld,
                'field_cn': MONEY_FIELD_LABELS_CN.get(fld, fld),
                'op_type': op.get('op_type') or op.get('operation') or 'replace',
                'old_value': op.get('old_value') if 'old_value' in op else op.get('previous_value'),
                'new_value': op.get('new_value') if 'new_value' in op else op.get('candidate_value'),
                'delta': op.get('delta'),
            })
        if not ops and isinstance(am.get('changed_fields'), dict):
            for fk, fv in am['changed_fields'].items():
                if isinstance(fv, dict):
                    ops.append({
                        'field': fk,
                        'field_cn': MONEY_FIELD_LABELS_CN.get(fk, fk),
                        'op_type': 'replace',
                        'old_value': fv.get('old'),
                        'new_value': fv.get('new'),
                        'delta': None,
                    })
        money_amendments_view.append({
            'target_id': am.get('target_quote_id') or am.get('inquiry_id') or inq_id,
            'version': am.get('version') or 1,
            'summary': am.get('summary') or '',
            'operations': ops,
        })
    # 若 changes 中有 update 但未进入 amendment_results，也补充展示确保每次修改清晰可见
    if not money_amendments_view:
        for ch in changes:
            if ch.get('event_type') == 'update' and isinstance(ch.get('changed_fields'), dict) and ch['changed_fields']:
                ops = [
                    {
                        'field': fk,
                        'field_cn': MONEY_FIELD_LABELS_CN.get(fk, fk),
                        'op_type': 'replace',
                        'old_value': fv.get('old') if isinstance(fv, dict) else None,
                        'new_value': fv.get('new') if isinstance(fv, dict) else fv,
                        'delta': None,
                    }
                    for fk, fv in ch['changed_fields'].items()
                    if fk != 'issues'
                ]
                if ops:
                    money_amendments_view.append({
                        'target_id': ch.get('inquiry_id') or inq_id,
                        'version': ch.get('version') or 1,
                        'summary': '同会话上下文要素更新',
                        'operations': ops,
                    })

    summary_badge = ''
    if grouped_offers:
        summary_badge = f'分档报价 · {len(money_quotes_view)} 档'
    elif tenor or rate_pct is not None or amount_wan is not None:
        parts = [p for p in [hx_dir or fund_dir, tenor, f'{rate_pct}%' if rate_pct is not None else '', f'{amount_wan:g}万' if isinstance(amount_wan, (int, float)) else ''] if p]
        summary_badge = ' '.join(parts)
    elif money_collaterals_view:
        total_bonds = sum(len(c['bond_items']) for c in money_collaterals_view)
        summary_badge = f'验券/债券清单 ({total_bonds}只)' if total_bonds else '验券请求'
    elif money_quotes_view:
        summary_badge = f'市场行情 ({len(money_quotes_view)}条)'

    issues_out = list(result.get('issues') or [])
    if focus_inq and focus_inq.get('issues'):
        for iss in focus_inq['issues']:
            if iss not in issues_out:
                issues_out.append(iss)
    pending_q = (result.get('state') or {}).get('pending_question')

    send_time_ms = int(message.get('send_time_ms') or format_epoch_ms(message.get('message_time')))

    if projected:
        records = result['money_rows']
        links = result.get('money_row_links') or []
    else:
        links = []
        records = project_money_rows(message, result, es_resolved=es_entities, business_rows=business_rows,
                                     price_memory=price_memory, row_links=links)
    if analysis.get('observation_only'):
        intents_cn = list(dict.fromkeys(r['intent'] for r in records if r.get('intent'))) or ['待核对']
        if analysis.get('allocation'):
            intents_cn.append('分户')
        if analysis.get('no_amount_reason'):
            intents_cn = ['押券条件']
        summary_badge = analysis.get('fact_warning') or (' / '.join(intents_cn) + f'（{len(records)}行）')
        # “无当轮业务”还包括待核行情和缺图，只有工作流明确给出普通应答时才改变展示。
        if analysis.get('ordinary_reply') is True and not (
                records or issues_out or analysis.get('fact_warning') or changes or pending_q
                or analysis.get('allocation') or analysis.get('no_amount_reason')):
            intents_cn = ['普通应答']
            summary_badge = intents_cn[0]
    if analysis.get('ignored_reason'):
        intents_cn = ['已忽略']
        summary_badge = '已忽略'
    return {
        'domain': 'money_market',
        'ignored_reason': analysis.get('ignored_reason') or '',
        'money_row_links': links,
        'money_rows': money_view_rows(
            {**message, 'raw_text': original_text} if original_text is not None else message,
            records,
            sequence if sequence is not None else message.get('step_no', ''),
        ),
        'message_id': message.get('message_id') or '',
        'message_time': message.get('message_time') or '',
        'send_time_ms': send_time_ms,
        'conversation_id': message.get('conversation_id') or '',
        'message_direction': message.get('message_direction') or 'sent',
        'role_label': '我方' if message.get('message_direction') != 'received' else '对手方',
        'sender_name': message.get('sender_name') or '',
        'counterparty_name': message.get('counterparty_name') or '',
        'raw_text': raw_text,
        'elapsed_ms': round(elapsed_ms, 2),
        'processing_status': result.get('processing_status', 'ok'),
        'inquiry_id': inq_id,
        'inquiry_status': status_code,
        'inquiry_status_cn': MONEY_STATUS_LABELS_CN.get(status_code, status_code),
        'intent_codes': [str(x) for x in raw_intents],
        'intent_cn': ' / '.join(intents_cn),
        'primary_intent_cn': intents_cn[0],
        'summary_badge': summary_badge,
        # 资金专属核心结构化要素
        'huaxia_repo_direction': hx_dir,
        'funding_direction': fund_dir,
        'repo_direction_cn': repo_dir_cn,
        'tenor': tenor,
        'tenor_options': tenor_options,
        'rate_pct': rate_pct,
        'pricing_conditions': pricing_conds,
        'amount_wan': amount_wan,
        'amount_parts_wan': amount_parts,
        'min_ticket_wan': min_ticket_wan,
        'collateral_types': collateral_types,
        'rating_requirement_raw': rating_req,
        'settlement_speed': ff.get('settlement_speed') or '',
        'settlement_raw': ff.get('settlement_raw') or '',
        'settlement_base_date': ff.get('settlement_base_date') or '',
        'our_account_raw': ff.get('our_account_raw') or '',
        'counterparty_account_raw': ff.get('counterparty_account_raw') or '',
        'counterparty_institution_raw': ff.get('counterparty_institution_raw') or '',
        'our_trader_raw': ff.get('our_trader_raw') or '',
        'counterparty_trader_raw': ff.get('counterparty_trader_raw') or '',
        'custody_market': ff.get('custody_market') or '',
        'tags': tags,
        'other_requirements_raw': ff.get('other_requirements_raw') or '',
        'missing_fields': [MONEY_FIELD_LABELS_CN.get(m, m) for m in ((focus_inq or {}).get('missing_fields') or [])],
        'pending_question': pending_q,
        'issues': issues_out,
        'money_inquiries': money_inquiries_view,
        'money_quotes': money_quotes_view,
        'money_collaterals': money_collaterals_view,
        'money_amendments': money_amendments_view,
        'repo_deals': repo_deals_view,
        'fuzzy_recognitions': result.get('fuzzy_entity_recognitions') or {},
        **focus_entities,
        'es_entities': _ui_entity_summary(es_entities),
        # 资金没有现券三路推送与现券专属字段，保持空安全值以防通用日志读取报错
        'bond_name': summary_badge,
        'is_deal': False,
        'is_match_pending': False,
        'deal_info': None,
        'batch_quotes': [],
        'amendments': money_amendments_view,
    }


class ThreeRouteDownstreamPusher:
    """【现券三路 + 可选资金出站】事务级 Outbox 下游推送器（支持持久化退避重试、HMAC 报文签名与死信手工重推）。

    业务域隔离契约：
    - 现券（spot_bond）对应三路独立接口：① 询价接口 (`inquiry`) / ② 成交接口 (`deal`) / ③ 批量报价接口 (`batch_quote`)；
    - 资金（money_market）严格不触发上述现券三路接口；仅当显式配置 `money_result_url` (`DOWNSTREAM_MONEY_URL`) 时，
      才向独立的 `money_result` (`huaxia.results.v1`) 路由投递。
    """

    def __init__(
        self,
        *,
        inquiry_url: str | None = None,
        deal_url: str | None = None,
        batch_quote_url: str | None = None,
        money_result_url: str | None = None,
        api_key: str | None = None,
        signing_secret: str | None = None,
        timeout: int = 10,
        max_attempts: int = 8,
        retry_base_ms: int = 1500,
        ca_file: str | None = None,
        db_store: UnifiedRelationalStore | None = None,
        on_retry_queued=None,
        logger: logging.Logger | None = None,
    ) -> None:
        self.urls = {
            'inquiry': validate_outbound_http_url(inquiry_url, allow_empty=True) or None,
            'deal': validate_outbound_http_url(deal_url, allow_empty=True) or None,
            'batch_quote': validate_outbound_http_url(batch_quote_url, allow_empty=True) or None,
        }
        self.money_result_url = validate_outbound_http_url(money_result_url, allow_empty=True) or None
        self.api_key = (api_key or 'huaxia-downstream-token').strip()
        self.signing_secret = (signing_secret or '').strip() or None
        self.timeout = int(timeout)
        self.max_attempts = max(1, int(max_attempts))
        self.retry_base_ms = max(100, int(retry_base_ms))
        self.ca_file = (ca_file or '').strip() or None
        self.db_store = db_store
        self.on_retry_queued = on_retry_queued
        self.logger = logger or logging.getLogger('huaxia.msg_receiver')
        self._local = threading.local()
        self._ssl_ctx_lock = threading.Lock()
        self._ssl_ctx: ssl.SSLContext | None = None
        self._audit_lock = threading.Lock()
        self._audit_log: deque[dict] = deque(maxlen=1000)
        self._stats = Counter()

    def _resolve_route_url(self, route: str) -> str | None:
        if route == 'money_result':
            return self.money_result_url
        return self.urls.get(route)

    def all_endpoints(self) -> dict[str, str | None]:
        out = dict(self.urls)
        if self.money_result_url is not None:
            out['money_result'] = self.money_result_url
        return out

    def update_endpoints(
        self,
        *,
        inquiry_url: str | None = None,
        deal_url: str | None = None,
        batch_quote_url: str | None = None,
        money_result_url: str | None = None,
    ) -> dict:
        val_inq = validate_outbound_http_url(inquiry_url, allow_empty=True) if inquiry_url is not None else None
        val_deal = validate_outbound_http_url(deal_url, allow_empty=True) if deal_url is not None else None
        val_bq = validate_outbound_http_url(batch_quote_url, allow_empty=True) if batch_quote_url is not None else None
        val_mm = validate_outbound_http_url(money_result_url, allow_empty=True) if money_result_url is not None else None
        if inquiry_url is not None:
            self.urls['inquiry'] = val_inq or None
        if deal_url is not None:
            self.urls['deal'] = val_deal or None
        if batch_quote_url is not None:
            self.urls['batch_quote'] = val_bq or None
        if money_result_url is not None:
            self.money_result_url = val_mm or None
        return self.all_endpoints()

    def _get_ssl_context(self) -> ssl.SSLContext:
        ctx = self._ssl_ctx
        if ctx is None:
            with self._ssl_ctx_lock:
                ctx = self._ssl_ctx
                if ctx is None:
                    ctx = ssl.create_default_context(cafile=self.ca_file)
                    self._ssl_ctx = ctx
        return ctx

    def _opener(self):
        op = getattr(self._local, 'opener', None)
        if op is None:
            op = urllib.request.build_opener(
                urllib.request.ProxyHandler({}),
                NoRedirectHandler(),
                urllib.request.HTTPSHandler(context=self._get_ssl_context()),
            )
            self._local.opener = op
        return op

    def _make_delivery_id(
        self,
        route: str,
        session_id: str,
        message_id: str,
        *,
        session_epoch: str | None = None,
        item_key: str | None = None,
    ) -> str:
        raw = f'huaxia.{route}.v1|{session_id}|{message_id}'
        if session_epoch:
            raw += f'|ep:{session_epoch}'
        if item_key:
            raw += f'|it:{item_key}'
        return hashlib.sha256(raw.encode('utf-8')).hexdigest()[:32]

    def build_route_payloads(
        self,
        domain: str,
        session_id: str,
        message: dict,
        result: dict,
        ui_view: dict,
        *,
        session_epoch: str | None = None,
    ) -> list[tuple[str, dict]]:
        """根据单条消息解析产出判定触发的下游路由：
        - 现券（spot_bond）：触发三路接口（inquiry / deal / batch_quote）；
        - 资金（money_market）：严格不触发任何现券三路接口；仅当显式配置 `money_result_url` 时触发独立 `money_result` 路由。
        """
        if result.get('processing_status') == 'security_blocked':
            return []
        if domain == 'money_market':
            if not self.money_result_url:
                return []
            mid = message.get('message_id') or ''
            now_s = utc_now_iso()
            did = self._make_delivery_id('money_result', session_id, mid, session_epoch=session_epoch)
            public_res = {k: v for k, v in result.items() if k != 'state'}
            return [(
                'money_result',
                {
                    'protocol': 'huaxia.results.v1',
                    'delivery_id': did,
                    'route': 'money_result',
                    'route_cn': '资金解析结果接口',
                    'domain': 'money_market',
                    'session_id': session_id,
                    'message_id': mid,
                    'pushed_at': now_s,
                    'inquiry_id': ui_view.get('inquiry_id') or '',
                    'inquiry_status': ui_view.get('inquiry_status') or '',
                    'intent_codes': ui_view.get('intent_codes') or [],
                    'result': public_res,
                },
            )]
        if domain != 'spot_bond':
            return []

        mid = message.get('message_id') or ''
        now_s = utc_now_iso()
        routes_to_push: list[tuple[str, dict]] = []

        analysis = result.get('message_analysis') if isinstance(result.get('message_analysis'), dict) else {}
        intents = result.get('message_intents') or []
        q_list = [q for q in (result.get('quote_results') or []) if isinstance(q, dict)]
        dl_list = [d for d in (result.get('deal_results') or []) if isinstance(d, dict)]
        t_inqs = analysis.get('target_inquiry_ids') or []
        t_fzs = analysis.get('target_fuzzy_inquiry_ids') or []

        # 路由 3：批量报价接口
        if message.get('message_direction') != 'sent' and q_list and (is_market_quote_intent(intents, t_inqs, dl_list)
                       or len(q_list) >= 2 or message.get('message_direction') == 'received'):
            did = self._make_delivery_id('batch_quote', session_id, mid, session_epoch=session_epoch)
            routes_to_push.append((
                'batch_quote',
                {
                    'protocol': 'huaxia.downstream.batch_quote.v1',
                    'delivery_id': did,
                    'route': 'batch_quote',
                    'route_cn': '批量报价接口',
                    'domain': domain,
                    'session_id': session_id,
                    'message_id': mid,
                    'pushed_at': now_s,
                    'quote_count': len(ui_view['batch_quotes']),
                    'parent_fuzzy_inquiry_id': ui_view.get('parent_fuzzy_inquiry_id') or None,
                    'quotes': ui_view['batch_quotes'],
                },
            ))

        # 路由 1：询价接口（支持单消息命中多笔目标询价时逐笔独立推送，单笔保持 100% 原 delivery_id 与报文契约）
        inquiry_intents = {'NEW_INQUIRY', 'FUZZY_INQUIRY', 'COUNTER_QUOTE', 'MODIFY', 'SUPPLEMENT', 'MATCH_CONFIRM', 'CANCEL'}
        if (t_inqs or t_fzs) and (set(intents) & inquiry_intents):
            if 'DEAL_REPORT' not in intents:
                cur_inqs = [x for x in (result.get('current_results') or []) if isinstance(x, dict)]
                final_inqs = [x for x in (result.get('final_results') or []) if isinstance(x, dict)]
                all_inqs = {x.get('inquiry_id'): x for x in [*cur_inqs, *final_inqs] if x.get('inquiry_id')}
                matched_inqs = [all_inqs[tid] for tid in dict.fromkeys(t_inqs) if tid in all_inqs]
                if len(matched_inqs) > 1:
                    all_amends = ui_view.get('amendments') or []
                    for idx, inq_obj in enumerate(matched_inqs):
                        inq_sum = _format_spot_inquiry_summary(inq_obj)
                        iid = inq_sum['inquiry_id']
                        did = self._make_delivery_id(
                            'inquiry',
                            session_id,
                            mid,
                            session_epoch=session_epoch,
                            item_key=str(iid or idx),
                        )
                        inq_amends = [
                            am for am in all_amends
                            if isinstance(am, dict) and (not am.get('inquiry_id') or am.get('inquiry_id') == iid)
                        ]
                        routes_to_push.append((
                            'inquiry',
                            {
                                'protocol': 'huaxia.downstream.inquiry.v1',
                                'delivery_id': did,
                                'route': 'inquiry',
                                'route_cn': '实时询价接口',
                                'domain': domain,
                                'session_id': session_id,
                                'message_id': mid,
                                'pushed_at': now_s,
                                'inquiry_id': iid,
                                'parent_fuzzy_inquiry_id': inq_sum['parent_fuzzy_inquiry_id'] or None,
                                'inquiry_status': inq_sum['inquiry_status'],
                                'intent_codes': ui_view['intent_codes'],
                                'intent_cn': ui_view['intent_cn'],
                                'bond_code': inq_sum['bond_code'],
                                'market': inq_sum['market'],
                                'bond_name': inq_sum['bond_name'],
                                'our_direction': inq_sum['our_direction'],
                                'our_direction_cn': inq_sum['our_direction_cn'],
                                'bid_yield_pct': inq_sum['bid_yield_pct'],
                                'bid_volume_wan': inq_sum['bid_volume_wan'],
                                'ofr_yield_pct': inq_sum['ofr_yield_pct'],
                                'ofr_volume_wan': inq_sum['ofr_volume_wan'],
                                'highlighted_target_side': inq_sum['highlighted_target_side'],
                                'highlighted_target_yield_pct': inq_sum['highlighted_target_yield_pct'],
                                'highlighted_note_cn': inq_sum['highlighted_note_cn'],
                                'our_account_raw': inq_sum['our_account_raw'],
                                'settlement_raw': inq_sum['settlement_raw'],
                                'exercise_flag': inq_sum['exercise_flag'],
                                'delivery_date': inq_sum['delivery_date'],
                                'delivery_date_cn': inq_sum['delivery_date_cn'],
                                'delivery_date_full_cn': inq_sum['delivery_date_full_cn'],
                                'shorthands': ui_view['shorthands'],
                                'amendments': inq_amends,
                            },
                        ))
                else:
                    did = self._make_delivery_id('inquiry', session_id, mid, session_epoch=session_epoch)
                    routes_to_push.append((
                        'inquiry',
                        {
                            'protocol': 'huaxia.downstream.inquiry.v1',
                            'delivery_id': did,
                            'route': 'inquiry',
                            'route_cn': '实时询价接口',
                            'domain': domain,
                            'session_id': session_id,
                            'message_id': mid,
                            'pushed_at': now_s,
                            'inquiry_id': ui_view['inquiry_id'],
                            'parent_fuzzy_inquiry_id': ui_view.get('parent_fuzzy_inquiry_id') or None,
                            'inquiry_status': ui_view['inquiry_status'],
                            'intent_codes': ui_view['intent_codes'],
                            'intent_cn': ui_view['intent_cn'],
                            'bond_code': ui_view['bond_code'],
                            'market': ui_view['market'],
                            'bond_name': ui_view['bond_name'],
                            'our_direction': ui_view['our_direction'],
                            'our_direction_cn': ui_view['our_direction_cn'],
                            'bid_yield_pct': ui_view['bid_yield_pct'],
                            'bid_volume_wan': ui_view['bid_volume_wan'],
                            'ofr_yield_pct': ui_view['ofr_yield_pct'],
                            'ofr_volume_wan': ui_view['ofr_volume_wan'],
                            'highlighted_target_side': ui_view['highlighted_target_side'],
                            'highlighted_target_yield_pct': ui_view['highlighted_target_yield_pct'],
                            'highlighted_note_cn': ui_view['highlighted_note_cn'],
                            'our_account_raw': ui_view['our_account_raw'],
                            'settlement_raw': ui_view['settlement_raw'],
                            'exercise_flag': ui_view.get('exercise_flag', ''),
                            'delivery_date': ui_view.get('delivery_date', ''),
                            'delivery_date_cn': ui_view.get('delivery_date_cn', ''),
                            'delivery_date_full_cn': ui_view.get('delivery_date_full_cn', ''),
                            'shorthands': ui_view['shorthands'],
                            'amendments': ui_view['amendments'],
                        },
                    ))

        # 路由 2：成交接口（支持单消息含多笔成交单时逐笔独立推送，单笔保持 100% 原 delivery_id 与报文契约）
        if dl_list and ui_view.get('deal_info'):
            # 成交接口与逐笔卡片同源。缺项不能由最后一笔或焦点询价补齐。
            deal_infos = ui_view.get('deal_list') or [_format_spot_deal_info(d, message) for d in dl_list]

            for idx, d_info in enumerate(deal_infos):
                item_k = str(d_info['deal_id'] or idx) if len(deal_infos) > 1 else None
                did = self._make_delivery_id('deal', session_id, mid, session_epoch=session_epoch, item_key=item_k)
                routes_to_push.append((
                    'deal',
                    {
                        'protocol': 'huaxia.downstream.deal.v1',
                        'delivery_id': did,
                        'route': 'deal',
                        'route_cn': '成交要素接口',
                        'domain': domain,
                        'session_id': session_id,
                        'message_id': mid,
                        'pushed_at': now_s,
                        'deal_id': d_info['deal_id'],
                        'inquiry_id': d_info['inquiry_id'],
                        'confirmation_stage': d_info['confirmation_stage'],
                        'confirmation_stage_cn': d_info['confirmation_stage_cn'],
                        'bond_code': d_info['bond_code'],
                        'market': d_info['market'],
                        'bond_name': d_info['bond_name'],
                        'yield_pct': d_info['yield_pct'],
                        'net_price': d_info['net_price'],
                        'volume_wan': d_info['volume_wan'],
                        'deal_five_elements': {
                            'remaining_tenor': d_info['remaining_tenor'],
                            'exercise_flag': d_info['exercise_flag'],
                            'is_exercise': d_info['is_exercise'],
                            'our_direction': d_info['our_direction'],
                            'our_direction_cn': d_info['our_direction_cn'],
                            'counterparty': d_info['counterparty'],
                            'clearing_time': d_info['clearing_time'],
                            'delivery_date': d_info.get('delivery_date', ''),
                            'delivery_date_cn': d_info.get('delivery_date_cn', ''),
                            'delivery_date_full_cn': d_info.get('delivery_date_full_cn', ''),
                        },
                        'all_deals_in_message': dl_list,
                    },
                ))

        return routes_to_push

    def _execute_http_delivery(
        self,
        route: str,
        target_url: str,
        payload: dict,
        *,
        prior_attempts: int = 0,
        inline_retries: int = 2,
    ) -> tuple[str, int | None, dict | None, str | None, int, float, int]:
        """执行 HTTP POST 投递，返回 (status, http_code, ack_body, err_msg, total_attempts, elapsed_ms, next_retry_at_ms)。"""
        t0 = time.perf_counter()
        body_bytes = json.dumps(payload, ensure_ascii=False, allow_nan=False).encode('utf-8')
        http_code: int | None = None
        ack_body: dict | None = None
        err_msg: str | None = None
        status = 'failed'
        transient = False
        attempts_used = int(prior_attempts)

        for local_try in range(1, max(1, int(inline_retries)) + 1):
            attempts_used += 1
            hdrs = {
                'Authorization': f'Bearer {self.api_key}',
                'Content-Type': 'application/json; charset=utf-8',
                'Idempotency-Key': payload['delivery_id'],
                'X-Huaxia-Route': route,
            }
            if self.signing_secret:
                ts_hdr, sig_hdr = sign_webhook_payload(self.signing_secret, body_bytes)
                hdrs['X-Huaxia-Timestamp'] = ts_hdr
                hdrs['X-Huaxia-Signature'] = sig_hdr
            req = urllib.request.Request(target_url, data=body_bytes, headers=hdrs, method='POST')
            try:
                with self._opener().open(req, timeout=self.timeout) as resp:
                    http_code = resp.status
                    raw_resp = resp.read(1024 * 1024)
                    ack_body = json.loads(raw_resp.decode('utf-8')) if raw_resp else {'accepted': True}
                    status = 'delivered'
                    err_msg = None
                    transient = False
                    break
            except urllib.error.HTTPError as he:
                http_code = he.code
                err_msg = f'HTTP_{he.code}'
                transient = he.code >= 500 or he.code in (408, 429)
                status = 'failed'
                if not transient or local_try >= inline_retries:
                    break
                time.sleep(0.15)
            except Exception as exc:
                err_msg = f'{type(exc).__name__}:{exc}'
                transient = True
                status = 'failed'
                if local_try >= inline_retries:
                    break
                time.sleep(0.15)

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        next_retry_ms = 0
        if status != 'delivered' and self.db_store is not None:
            if transient and attempts_used < self.max_attempts:
                status = 'retry_pending'
                backoff_ms = min(300_000, self.retry_base_ms * (2 ** max(0, attempts_used - 1)))
                next_retry_ms = epoch_ms_now() + backoff_ms
            else:
                status = 'dead_letter'
        return status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms

    def push_for_message(
        self,
        domain: str,
        session_id: str,
        message: dict,
        result: dict,
        ui_view: dict,
        *,
        session_epoch: str | None = None,
        turn_no: int = 0,
        route_payloads: list[tuple[str, dict]] | None = None,
        persisted: bool = False,
    ) -> list[dict]:
        deliveries = []
        items = (
            route_payloads
            if route_payloads is not None
            else self.build_route_payloads(domain, session_id, message, result, ui_view, session_epoch=session_epoch)
        )
        queued_retry = False
        for route, payload in items:
            if persisted and self.db_store is not None:
                claimed = self.db_store.claim_due_outbox_delivery(
                    delivery_id=payload['delivery_id'], lease_ms=2 * self.timeout * 1000 + 10_000,
                )
                if claimed is None:
                    current = self.db_store.get_outbox_delivery(payload['delivery_id'])
                    if current is not None:
                        current.pop('raw_target_url', None)
                        deliveries.append(current)
                    continue
                delivered = self.deliver_outbox_item(claimed, inline_retries=2)
                deliveries.append(delivered)
                queued_retry |= delivered['status'] == 'retry_pending'
                continue
            target_url = self._resolve_route_url(route)
            if target_url:
                status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms = self._execute_http_delivery(
                    route,
                    target_url,
                    payload,
                    prior_attempts=0,
                    inline_retries=2,
                )
            else:
                status = 'recorded_dry_run'
                http_code = None
                ack_body = None
                err_msg = None
                attempts_used = 0
                elapsed_ms = 0.0
                next_retry_ms = 0

            rec = {
                'delivery_id': payload['delivery_id'],
                'route': route,
                'route_cn': payload.get('route_cn', route),
                'domain': domain,
                'session_id': session_id,
                'session_epoch': session_epoch or '',
                'turn_no': turn_no,
                'message_id': message['message_id'],
                'raw_target_url': target_url or '',
                'target_url': target_url or '(未配置外部URL，已生成标准报文记入数据库 Outbox 审计队列)',
                'status': status,
                'http_status': http_code,
                'attempts': attempts_used,
                'max_attempts': self.max_attempts,
                'error': err_msg,
                'elapsed_ms': elapsed_ms,
                'pushed_at': payload['pushed_at'],
                'payload': payload,
                'ack': ack_body,
            }
            if self.db_store is not None:
                self.db_store.save_outbox_record(rec, next_retry_at_ms=next_retry_ms, max_attempts=self.max_attempts)
            if status == 'retry_pending':
                queued_retry = True
            public_rec = {k: v for k, v in rec.items() if k != 'raw_target_url'}
            deliveries.append(public_rec)
            with self._audit_lock:
                self._audit_log.appendleft(public_rec)
                self._stats[f'{route}:{status}'] += 1
                self._stats['total'] += 1
            log_fn = self.logger.warning if status in ('failed', 'retry_pending', 'dead_letter') else self.logger.info
            log_fn(
                '[DELIVER] route=%s status=%s session=%s message_id=%s delivery_id=%s http=%s attempts=%d elapsed_ms=%.2f url=%s err=%s',
                route,
                status,
                session_id,
                message['message_id'],
                payload['delivery_id'][:16],
                http_code,
                attempts_used,
                elapsed_ms,
                target_url or 'dry-run',
                err_msg or '-',
            )
        if queued_retry and callable(self.on_retry_queued):
            self.on_retry_queued()
        return deliveries

    def deliver_outbox_item(self, item: dict, *, inline_retries: int = 1) -> dict:
        """供后台 Outbox 退避重试线程或手工重推接口对单条 Outbox 记录执行投递（保持 payload 零篡改）。"""
        route = item['route']
        target_url = item.get('raw_target_url') or self._resolve_route_url(route) or ''
        payload = item['payload']
        now_pushed = utc_now_iso()
        prior_attempts = int(item.get('attempts') or 0)
        if not target_url:
            rec = {
                **item,
                'raw_target_url': '',
                'target_url': '(未配置外部URL，仍处于 dry-run 待绑定状态)',
                'status': 'recorded_dry_run',
                'pushed_at': now_pushed,
                'payload': payload,
            }
            if self.db_store is not None:
                self.db_store.save_outbox_record(rec, next_retry_at_ms=0, max_attempts=self.max_attempts)
            return {k: v for k, v in rec.items() if k not in ('raw_target_url', 'lease_id')}

        status, http_code, ack_body, err_msg, attempts_used, elapsed_ms, next_retry_ms = self._execute_http_delivery(
            route,
            target_url,
            payload,
            prior_attempts=prior_attempts,
            inline_retries=inline_retries,
        )
        rec = {
            **item,
            'raw_target_url': target_url,
            'target_url': target_url,
            'status': status,
            'http_status': http_code,
            'attempts': attempts_used,
            'max_attempts': self.max_attempts,
            'error': err_msg,
            'elapsed_ms': elapsed_ms,
            'pushed_at': now_pushed,
            'payload': payload,
            'ack': ack_body,
        }
        if self.db_store is not None:
            saved = self.db_store.save_outbox_record(rec, next_retry_at_ms=next_retry_ms, max_attempts=self.max_attempts)
            if not saved:
                current = self.db_store.get_outbox_delivery(item['delivery_id']) or item
                return {k: v for k, v in current.items() if k not in ('raw_target_url', 'lease_id')}
        public_rec = {k: v for k, v in rec.items() if k not in ('raw_target_url', 'lease_id')}
        with self._audit_lock:
            self._audit_log.appendleft(public_rec)
            self._stats[f'{route}:{status}'] += 1
            self._stats['total'] += 1
        return public_rec

    def retry_delivery_by_id(self, delivery_id: str) -> dict | None:
        """手工触发死信/失败/DryRun 投递单重推 (`POST /v1/deliveries/{delivery_id}/retry`)。"""
        if self.db_store is not None:
            existing = self.db_store.get_outbox_delivery(delivery_id)
            if existing is None:
                return None
            eff_url = self._resolve_route_url(existing['route']) or existing.get('raw_target_url') or ''
            # 手工重推时若此前已耗尽死信上限，重置 attempts=0 重新给予完整尝试配额
            if int(existing.get('attempts') or 0) >= self.max_attempts:
                existing['attempts'] = 0
            marked = self.db_store.mark_outbox_for_manual_retry(
                delivery_id, override_url=eff_url, lease_ms=self.timeout * 1000 + 10_000,
            )
            if marked is None:
                return {k: v for k, v in existing.items() if k != 'raw_target_url'}
            marked['attempts'] = existing['attempts']
            return self.deliver_outbox_item(marked)

        with self._audit_lock:
            found = next((dict(x) for x in self._audit_log if x['delivery_id'] == delivery_id), None)
        if found is None:
            return None
        found['raw_target_url'] = self._resolve_route_url(found['route']) or ''
        return self.deliver_outbox_item(found)

    def list_deliveries(
        self,
        route: str | None = None,
        session_id: str | None = None,
        limit: int = 100,
        *,
        domain: str | None = None,
        status: str | None = None,
        offset: int = 0,
    ) -> list[dict]:
        if self.db_store is not None:
            return self.db_store.list_outbox_deliveries(
                route=route,
                session_id=session_id,
                domain=domain,
                status=status,
                limit=limit,
                offset=offset,
            )
        with self._audit_lock:
            items = list(self._audit_log)
        if route:
            items = [x for x in items if x['route'] == route]
        if session_id:
            items = [x for x in items if x['session_id'] == session_id]
        if domain:
            items = [x for x in items if x.get('domain') == domain]
        if status:
            items = [x for x in items if x.get('status') == status]
        off = max(0, int(offset))
        lim = max(1, min(int(limit), 500))
        return items[off : off + lim]

    def stats_snapshot(self) -> dict:
        if self.db_store is not None:
            return {'endpoints': self.all_endpoints(), 'counts': self.db_store.outbox_counts_snapshot()}
        with self._audit_lock:
            return {'endpoints': self.all_endpoints(), 'counts': dict(self._stats)}


def _normalize_mode(mode: str | None, fallback: str = 'auto') -> str:
    m = (mode or '').strip().lower()
    if m == 'local':
        return 'dsl'
    if m in ('auto', 'dify', 'dsl'):
        return m
    return fallback


def _resolve_entity_index_schema_path(root: Path = ROOT) -> Path:
    primary = root / 'deploy' / 'intranet' / 'runtime' / 'entity_index.json'
    if primary.is_file():
        return primary
    fallback = root / 'runtime' / 'entity_index.json'
    if fallback.is_file():
        return fallback
    return primary


class SessionEngineHub:
    """会话级并发调度、双场景独立 Dify 工作流路由与上下文状态中心（不同会话并行、同会话严格串行）。"""

    def __init__(
        self,
        *,
        engine_mode: str = 'auto',
        spot_mode: str | None = None,
        spot_dify_url: str | None = None,
        spot_dify_key: str | None = None,
        spot_workflow_name: str | None = None,
        spot_dsl_path: str | Path | None = None,
        spot_timeout: int = 300,
        money_mode: str | None = None,
        money_dify_url: str | None = None,
        money_dify_key: str | None = None,
        money_workflow_name: str | None = None,
        money_dsl_path: str | Path | None = None,
        money_timeout: int = 300,
        ca_file: str | None = None,
        env_file_path: Path | None = None,
        max_workers: int = 8,
        max_sessions: int = 2000,
        max_turns_per_session: int = 200,
        max_qidian_cache: int = 50000,
        pusher: ThreeRouteDownstreamPusher | None = None,
        es_service: EsFuzzyService | None = None,
        db_store: UnifiedRelationalStore | None = None,
        mq_publisher: MqQueuePublisher | None = None,
        ws_hub: MqWebSocketStreamHub | None = None,
        kafka_bootstrap_servers: str | None = None,
        source_auth: SourceAuthRegistry | None = None,
        qidian_ingest_mode: str = 'sync',
        upstream_webhook_secret: str | None = None,
        start_background_workers: bool = False,
        journal_path: Path | None = None,
        logger: logging.Logger | None = None,
        media_store: MediaStore | None = None,
        llm_enabled: bool | None = None,
        im_atomic_file_check: bool | None = None,
        spot_engine_driver: str | None = None,
        spot_parser_driver=None,
        repo_engine_driver: str | None = None,
        repo_parser_driver=None,
        parser_router: ParserMasterRouter | None = None,
        tester_sandbox: bool = False,
        workflow_source: SessionEngineHub | None = None,
        tester_settings_snapshot: dict | None = None,
        production_identity_defaults: bool = False,
        replay_mode: bool = False,
    ) -> None:
        self.tester_sandbox = tester_sandbox
        self.workflow_source = workflow_source
        self.workflow_revision = {'spot_bond': 0, 'money_market': 0}
        self.replay_scope = None
        self._replay_mode = bool(replay_mode)
        self._managed_tester = tester_sandbox and tester_settings_snapshot is not None
        self._require_tester_dify = bool(tester_sandbox and (
            bool(workflow_source and workflow_source.require_tester_dify)
            or (tester_settings_snapshot is not None and (
                engine_mode == 'dify' or spot_mode == 'dify' or money_mode == 'dify'
                or (engine_mode == 'auto' and (
                    (spot_dify_url and spot_dify_key) or (money_dify_url and money_dify_key)
                ))
            ))
        ))
        self.logger = logger or logging.getLogger('huaxia.msg_receiver')
        self.max_workers = max(1, int(max_workers))
        self._max_sessions = max(16, int(max_sessions))
        self._max_turns_per_session = max(8, int(max_turns_per_session))
        self._max_qidian_cache = max(64, int(max_qidian_cache))
        self.db_store = db_store
        self.source_auth = source_auth or SourceAuthRegistry.from_env()
        self.parser_router = parser_router or ParserMasterRouter.from_env(source_auth=self.source_auth)
        norm_qmode = str(qidian_ingest_mode or 'sync').strip().lower()
        self.qidian_ingest_mode = 'async' if norm_qmode == 'async' else 'sync'
        self.upstream_webhook_secret = (upstream_webhook_secret or '').strip() or None
        self.pusher = pusher or ThreeRouteDownstreamPusher(logger=self.logger)
        if self.db_store is not None and self.pusher.db_store is None:
            self.pusher.db_store = self.db_store
        default_samples = ROOT / 'datasets' / 'es_sync_samples'
        self.es_service = es_service or EsFuzzyService(
            sync_dir=default_samples if default_samples.is_dir() else None,
            index_schema_path=_resolve_entity_index_schema_path(),
        )
        if workflow_source is not None:
            self._business_es_settings, self._business_es_tester = None, False
            self._business_es = workflow_source._business_es
        else:
            self._business_es_settings, self._business_es_tester = self._business_es_source(
                tester_sandbox, tester_settings_snapshot, explicit_es_service=es_service is not None,
            )
            self._business_es = (
                business_es_override(self._business_es_settings, tester=self._business_es_tester)
                if self._business_es_settings is not None else None
            )
        eff_kafka = (
            kafka_bootstrap_servers
            if kafka_bootstrap_servers is not None
            else os.environ.get('KAFKA_BOOTSTRAP_SERVERS', '')
        ).strip()
        self.ws_hub = ws_hub or MqWebSocketStreamHub(
            kafka_bootstrap_servers=eff_kafka,
            auto_start_consumer=bool(eff_kafka),
            logger=self.logger,
        )
        self.mq_publisher = mq_publisher or MqQueuePublisher(
            db_store=self.db_store,
            spool_path=(journal_path.parent / 'mq_outbox.jsonl') if journal_path is not None else None,
            kafka_bootstrap_servers=eff_kafka,
            ws_hub=self.ws_hub,
        )
        if self.db_store is not None and getattr(self.mq_publisher, 'db_store', None) is None:
            self.mq_publisher.db_store = self.db_store
        if getattr(self.mq_publisher, 'ws_hub', None) is None and hasattr(self.mq_publisher, 'ws_hub'):
            self.mq_publisher.ws_hub = self.ws_hub
        if self._replay_mode:
            # 隔离回放引擎只经共享工作流执行，不建 BondPipeline/RepoPipeline（防止泄漏 hx-review-0 后台线程）。
            self.bond_pipeline = None
            self.repo_pipeline = None
        else:
            self.bond_pipeline = self._init_domain_pipeline(BondPipeline, self.business_es_service)
            self.repo_pipeline = self._init_domain_pipeline(RepoPipeline, self.business_es_service)
        self._llm_policy: dict[str, str] = {
            k: 'assist' if True else 'off'
            for k in ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review')
        }
        self.journal_path = journal_path
        if media_store is None:
            raw_media = (os.environ.get('MSG_RECEIVER_MEDIA_DIR') or '').strip()
            if raw_media:
                media_root = Path(raw_media) if Path(raw_media).is_absolute() else (ROOT / raw_media)
            elif journal_path is not None:
                media_root = Path(journal_path).parent / 'media'
            else:
                media_root = ROOT / 'outputs' / 'msg_receiver_runtime' / 'media'
            media_store = MediaStore(
                media_root,
                max_bytes=_env_int('IM_FILE_MAX_BYTES', 100 * 1024 * 1024, 1, 150 * 1024 * 1024),
                db_store=db_store,
            )
        self.media_store = media_store
        # 外部 IM 单条消息：重排窗口（毫秒）、缺省业务域与附件原子退回校验开关
        self.im_reorder_window_ms = _env_int('IM_REORDER_WINDOW_MS', 1500, 0, 60_000)
        dflt_dom = (os.environ.get('IM_DEFAULT_DOMAIN') or 'spot_bond').strip().lower()
        self.im_default_domain = dflt_dom if dflt_dom in ('spot_bond', 'money_market') else 'spot_bond'
        self.im_atomic_file_check = (
            _parse_bool_flag(os.environ.get('IM_ATOMIC_FILE_CHECK'), True)
            if im_atomic_file_check is None
            else bool(im_atomic_file_check)
        )
        self._llm_enabled_explicit = llm_enabled is not None or ('LLM_ENABLED' in os.environ)
        self.llm_enabled = (
            _parse_bool_flag(os.environ.get('LLM_ENABLED'), True)
            if llm_enabled is None
            else bool(llm_enabled)
        )
        self.env_file_path = env_file_path
        self.ca_file = (ca_file or '').strip() or None
        self._journal_lock = threading.Lock()
        self._config_lock = threading.RLock()
        self._tls = threading.local()
        settings = (tester_settings_snapshot or {}) if tester_sandbox else os.environ
        self._own_identity = build_identity_profile_from_env(settings, production_default_masks=production_identity_defaults)
        self.deal_condition_rule = (settings.get('REPO_DEAL_CONDITION_RULE') or '').strip()

        clean_spot_url = validate_outbound_http_url(spot_dify_url, allow_empty=True).rstrip('/')
        clean_money_url = validate_outbound_http_url(money_dify_url, allow_empty=True).rstrip('/')

        raw_spot_drv = (
            spot_engine_driver
            if spot_engine_driver is not None
            else (os.environ.get('SPOT_ENGINE_DRIVER') or 'auto')
        ).strip().lower()
        if raw_spot_drv not in ('auto', 'msg_parser', 'bond_parser', 'dsl', 'dify_legacy'):
            raise ValueError(f'INVALID_SPOT_ENGINE_DRIVER:{raw_spot_drv}')
        if raw_spot_drv == 'dify_legacy' and not (clean_spot_url and (spot_dify_key or '').strip()):
            raise ValueError('DIFY_LEGACY_REQUIRES_URL_AND_KEY:spot_bond')
        self.spot_engine_driver = raw_spot_drv
        self.spot_parser_driver = spot_parser_driver
        if self.spot_engine_driver in ('msg_parser', 'bond_parser') and self.spot_parser_driver is None:
            from huaxia.bond_parser import build_bond_parser_driver
            self.spot_parser_driver = build_bond_parser_driver(fuzzy_service=self.business_es_service)

        raw_repo_drv = (
            repo_engine_driver
            if repo_engine_driver is not None
            else (os.environ.get('REPO_ENGINE_DRIVER') or 'auto')
        ).strip().lower()
        if raw_repo_drv not in ('auto', 'repo_parser', 'dsl', 'dify_legacy'):
            raise ValueError(f'INVALID_REPO_ENGINE_DRIVER:{raw_repo_drv}')
        if raw_repo_drv == 'dify_legacy' and not (clean_money_url and (money_dify_key or '').strip()):
            raise ValueError('DIFY_LEGACY_REQUIRES_URL_AND_KEY:money_market')
        self.repo_engine_driver = raw_repo_drv
        self.repo_parser_driver = repo_parser_driver
        if self.repo_engine_driver == 'repo_parser' and self.repo_parser_driver is None:
            from huaxia.repo_parser import build_repo_parser_driver
            self.repo_parser_driver = build_repo_parser_driver(fuzzy_service=self.business_es_service)
        if not self.llm_enabled:
            self._llm_policy = {k: 'off' for k in self._llm_policy}

        self.engine_mode = _normalize_mode(engine_mode, 'auto')
        self._workflow_cfg = {
            'spot_bond': {
                'mode': _normalize_mode(spot_mode, self.engine_mode) if spot_mode else self.engine_mode,
                'base_url': clean_spot_url,
                'api_key': (spot_dify_key or '').strip(),
                'workflow_name': (spot_workflow_name or '华夏现券多券上下文识别').strip(),
                'dsl_path': str(spot_dsl_path or 'dify/huaxia-spot-bond-context.yml'),
                'timeout': int(spot_timeout or 300),
            },
            'money_market': {
                'mode': _normalize_mode(money_mode, self.engine_mode) if money_mode else self.engine_mode,
                'base_url': clean_money_url,
                'api_key': (money_dify_key or '').strip(),
                'workflow_name': (money_workflow_name or '华夏资金上下文识别').strip(),
                'dsl_path': str(money_dsl_path or 'dify/huaxia-context.yml'),
                'timeout': int(money_timeout or 300),
            },
        }
        self._dify_clients: dict[str, LiveDify118Client | None] = {'spot_bond': None, 'money_market': None}
        self._dsl_executors: dict[str, DifyDslNodeExecutor] = {}
        self._rebuild_workflow_runtimes()

        self._registry_lock = threading.Lock()
        self._sessions: OrderedDict[tuple[str, str], dict] = OrderedDict()
        self._qidian_lock = threading.Lock()
        self._qidian_batches: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._qidian_messages: OrderedDict[str, str] = OrderedDict()
        self._qidian_inflight_batches: dict[tuple[str, str], tuple[str, threading.Event]] = {}
        self._qidian_inflight_messages: dict[str, tuple[str, threading.Event]] = {}
        self._qidian_status: OrderedDict[str, dict] = OrderedDict()
        self._im_session_barriers: dict[tuple[str, str], dict[str, tuple[int, int]]] = {}
        self._im_inline_held: dict[tuple[str, str], list[tuple[int, int, str, str, dict]]] = {}
        # 兼容无序号的同步采集端。按消息键引用计数加锁（PERF-P1-5），跨进程以持久回执为准。
        self._sync_key_locks_guard = threading.Lock()
        self._sync_key_locks: dict[str, list] = {}
        self._sync_receipts: OrderedDict[str, dict] = OrderedDict()
        self._repo_raw_msg_lock = threading.Lock()
        self._repo_raw_msg_cond = threading.Condition(self._repo_raw_msg_lock)
        self._repo_raw_msg_inflight: set[tuple[str, str]] = set()
        self._repo_raw_msg_emitted: OrderedDict[tuple[str, str], bool] = OrderedDict()
        self._metrics_lock = threading.Lock()
        self._quota_pause_lock = threading.Lock()
        self._quota_paused_until: float = 0.0
        self._quota_pause_seconds: float = max(1.0, float(os.environ.get('DIFY_QUOTA_PAUSE_SECONDS') or 60.0))
        self._active_sessions = 0
        self._peak_parallel_sessions = 0
        self._total_parsed = 0
        self.tester_jobs = TesterJobs(self)
        self._dispatcher = SessionParallelDispatcher(
            self.tester_jobs.dispatch,
            max_workers=self.max_workers,
        )
        parse_workers = _env_int('ASYNC_PARSE_WORKERS', max(4, self.max_workers), 1, 64)
        deliver_workers = _env_int('ASYNC_DELIVER_WORKERS', max(4, self.max_workers), 1, 64)
        self._bg_coordinator = BackgroundIntegrationCoordinator(
            claim_and_parse_one=self._bg_claim_and_parse_one,
            claim_and_deliver_one=self._bg_claim_and_deliver_one,
            parse_workers=parse_workers,
            deliver_workers=deliver_workers,
            poll_interval_sec=float(os.environ.get('INTEGRATION_POLL_SECONDS') or '0.5'),
            logger=self.logger,
        )
        self.pusher.on_retry_queued = self._bg_coordinator.deliver_wakeup.notify_all
        if not tester_sandbox:
            self._restore_persisted_runtime_configs()
        elif workflow_source is None and self.db_store is not None:
            # 测试台仅恢复本地维护的身份，绝不恢复业务推送、路由或生产数据源。
            saved_identity = self.db_store.load_config('own_identity')
            if isinstance(saved_identity, dict):
                self._own_identity = normalize_identity_profile(saved_identity)
        if self.db_store is not None and start_background_workers:
            self._bg_coordinator.start()
        # MQ outbox 后台自动补投（MQ_OUTBOX_RETRY_INTERVAL_S，默认 5 秒，0 关闭）
        if start_background_workers and hasattr(self.mq_publisher, 'start_background_drain_from_env'):
            self.mq_publisher.start_background_drain_from_env(logger=self.logger)

    @property
    def business_es_service(self):
        # 解析、回放和联网共享业务只读源。手工模糊匹配和后台同步仍使用管理入口自己的服务。
        if self.workflow_source is not None and self.es_service is self.workflow_source.es_service:
            # 测试台子引擎跟随共享源的运行时切换（如管理台切到 db_direct）。
            return self.workflow_source.business_es_service
        return self._business_es if self._business_es is not None else self.es_service

    @staticmethod
    def _business_es_source(tester_sandbox, snapshot, *, explicit_es_service):
        """返回业务只读源的配置来源与是否按测试口径（无配置时不含样本）。

        - 非测试：读进程环境，按生产口径。
        - 测试且有快照：只读快照。
        - 测试但无快照：显式 `BUSINESS_ES_*` 环境优先；调用方未注入服务时不得回落到含样本的本地索引。
        """
        if not tester_sandbox:
            return os.environ, False
        if snapshot is not None:
            return snapshot, True
        explicit_env = any(str(os.environ.get(k) or '').strip() for k in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL'))
        if explicit_env or not explicit_es_service:
            return os.environ, True
        return None, True

    def refresh_business_es(self):
        """管理台切换主数据来源后重算业务只读源。未显式指定 BUSINESS_ES_* 时跟随管理入口当前来源模式。"""
        if self.workflow_source is not None:
            return self.workflow_source.refresh_business_es()
        base = self._business_es_settings
        if base is None:
            return self.business_es_service
        settings = dict(base)
        if any(str(settings.get(k) or '').strip() for k in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL')):
            # 显式指定的业务源不随管理入口切换。
            return self.business_es_service
        settings['MASTER_DATA_SOURCE_MODE'] = getattr(self.es_service, 'source_mode', '') or ''
        new_reader = business_es_override(settings, tester=self._business_es_tester)
        cur_reader = self._business_es
        if (new_reader is not None and cur_reader is not None
                and getattr(new_reader, 'business_disabled', False) and getattr(cur_reader, 'business_disabled', False)):
            return self.business_es_service
        with self._config_lock:
            old_reader, self._business_es = self._business_es, new_reader
            current = self.business_es_service
            if old_reader is not new_reader:
                prev = old_reader if old_reader is not None else self.es_service
                for attr_name in ('bond_pipeline', 'repo_pipeline', 'spot_parser_driver', 'repo_parser_driver'):
                    target = getattr(self, attr_name, None)
                    if target is not None and getattr(target, 'fuzzy_service', None) is prev:
                        try:
                            target.fuzzy_service = current
                        except Exception:
                            pass
        if old_reader is not None and old_reader is not new_reader:
            try:
                old_reader.close()
            except Exception:
                self.logger.warning('[ES] closing previous business reader failed')
        return current

    @staticmethod
    def _init_domain_pipeline(cls, fuzzy_service: EsFuzzyService):
        try:
            params = inspect.signature(cls.__init__).parameters
            if 'fuzzy_service' in params or any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values()):
                pipe = cls(fuzzy_service=fuzzy_service)
            else:
                pipe = cls()
        except Exception:
            pipe = cls()
        if not hasattr(pipe, 'fuzzy_service') or getattr(pipe, 'fuzzy_service', None) is None:
            try:
                pipe.fuzzy_service = fuzzy_service
            except Exception:
                pass
        return pipe

    def get_llm_policy(self) -> dict:
        for target in (getattr(self, 'spot_parser_driver', None), getattr(self, 'bond_pipeline', None)):
            if target is None:
                continue
            for mname in ('get_llm_policy', 'get_policy'):
                fn = getattr(target, mname, None)
                if callable(fn):
                    return fn()
        with self._config_lock:
            return {'llm_enabled': self.llm_enabled, 'flows': dict(self._llm_policy)}

    def set_llm_policy(self, policy: dict | str, *, actor: str = '', reason: str = '') -> dict:
        for target in (getattr(self, 'spot_parser_driver', None), getattr(self, 'bond_pipeline', None)):
            if target is None:
                continue
            for mname in ('set_llm_policy', 'set_policy'):
                fn = getattr(target, mname, None)
                if callable(fn):
                    try:
                        return fn(policy, actor=actor, reason=reason)
                    except TypeError:
                        return fn(policy)
        with self._config_lock:
            if isinstance(policy, str):
                mode = policy.strip().lower()
                for k in self._llm_policy:
                    self._llm_policy[k] = mode
            elif isinstance(policy, dict):
                src = policy.get('flows') if isinstance(policy.get('flows'), dict) else policy
                for k, v in src.items():
                    if k in self._llm_policy and isinstance(v, str):
                        self._llm_policy[k] = v.strip().lower()
            return {'llm_enabled': self.llm_enabled, 'flows': dict(self._llm_policy)}

    def close(self) -> None:
        if getattr(self, 'test_replays', None) is not None:
            self.test_replays.close()
        if hasattr(getattr(self, 'mq_publisher', None), 'stop_background_drain'):
            self.mq_publisher.stop_background_drain()
        self._bg_coordinator.stop()
        self._dispatcher.close()
        for attr_name in ('spot_parser_driver', 'repo_parser_driver', 'bond_pipeline', 'repo_pipeline'):
            drv_obj = getattr(self, attr_name, None)
            if drv_obj is not None and hasattr(drv_obj, 'close'):
                try:
                    drv_obj.close()
                except Exception:
                    pass
        if getattr(self, 'ws_hub', None) is not None:
            self.ws_hub.stop()
        if getattr(self, 'mq_publisher', None) is not None and hasattr(self.mq_publisher, 'close'):
            self.mq_publisher.close()
        if self._business_es is not None and self.workflow_source is None:
            self._business_es.close()
        if self.db_store is not None:
            self.db_store.close()

    def _restore_persisted_runtime_configs(self) -> None:
        if self.db_store is None:
            return
        try:
            saved_ds = self.db_store.load_config('downstream_endpoints')
            if isinstance(saved_ds, dict):
                # 仅在当前进程未显式通过构造参数指定下游 URL 时从数据库恢复
                if not any(self.pusher.urls.values()) and self.pusher.money_result_url is None:
                    self.pusher.update_endpoints(
                        inquiry_url=saved_ds.get('inquiry'),
                        deal_url=saved_ds.get('deal'),
                        batch_quote_url=saved_ds.get('batch_quote'),
                        money_result_url=saved_ds.get('money_result'),
                    )
            saved_rt = self.db_store.load_config('source_routing')
            if isinstance(saved_rt, dict):
                self.source_auth.update_routing(
                    source_domains=saved_rt.get('source_domains'),
                    account_domains=saved_rt.get('account_domains'),
                    default_domain=saved_rt.get('default_domain'),
                )
                self.parser_router.update_config(
                    {
                        'source_domains': saved_rt.get('source_domains'),
                        'account_domains': saved_rt.get('account_domains'),
                    }
                )
            saved_rc = self.db_store.load_config('router_config')
            if isinstance(saved_rc, dict):
                self.parser_router.update_config(saved_rc, source_auth=self.source_auth)
            if not self._llm_enabled_explicit:
                saved_wf = self.db_store.load_config('workflows_meta')
                if isinstance(saved_wf, dict) and 'llm_enabled' in saved_wf:
                    self.llm_enabled = _parse_bool_flag(saved_wf.get('llm_enabled'), self.llm_enabled)
                    self._rebuild_workflow_runtimes(sync_drivers=True)
            saved_mdm = self.db_store.load_config('master_data_fuzzy_config')
            if isinstance(saved_mdm, dict):
                es_upd_params = inspect.signature(self.es_service.update_config).parameters
                if 'source_mode' in es_upd_params:
                    saved_source = saved_mdm.get('master_db')
                    if isinstance(saved_source, dict):
                        saved_source = {k: v for k, v in saved_source.items() if k != 'password'}
                    try:
                        self.es_service.update_config(
                            source_mode=saved_mdm.get('source_mode'), master_db=saved_source,
                        )
                        if saved_mdm.get('source_mode') is not None:
                            self.refresh_business_es()
                    except ValueError:
                        self.logger.warning('[DB] master data configuration rejected, retaining startup settings')
            saved_id = self.db_store.load_config('own_identity')
            if isinstance(saved_id, dict):
                with self._config_lock:
                    self._own_identity = normalize_identity_profile(saved_id)
        except Exception:
            self.logger.exception('[DB] failed to restore persisted runtime configs')

    @property
    def _last_dispatched_files(self) -> list[dict]:
        return list(getattr(self._tls, 'last_dispatched_files', ()) or ())

    @_last_dispatched_files.setter
    def _last_dispatched_files(self, value: list[dict] | None) -> None:
        self._tls.last_dispatched_files = list(value or ())

    def _own_identity_profile(self) -> dict:
        src = self.workflow_source or self
        with src._config_lock:
            return copy.deepcopy(src._own_identity)

    @staticmethod
    def _for_workflow(profile):
        # 管理页保留全量清单。下发时只提供生效条目，避免停用/在测交易员再次从兼容的 UIN 列命中。
        include_test = profile.get('treat_active_test_traders_as_own', True)
        traders = profile.get('own_traders') or []
        if not traders:
            return profile
        active = [
            {k: v for k, v in trader.items() if k != 'note'} for trader in traders
            if trader.get('enabled', True) and (include_test or not trader.get('is_test'))
        ]
        return {**profile, 'own_traders': active, 'own_trader_uins': [r['uin'] for r in active]}

    def active_identity_snapshot(self):
        return self._for_workflow(self._own_identity_profile())

    def own_identity_snapshot(self) -> dict:
        prof = self._own_identity_profile()
        traders = prof.get('own_traders') or []
        treat_test = bool(prof.get('treat_active_test_traders_as_own', True))
        prof['own_trader_uins'] = self._for_workflow(prof)['own_trader_uins']
        prof['active_trader_count'] = sum(
            1 for t in traders
            if isinstance(t, dict) and t.get('enabled', True) and (treat_test or not t.get('is_test'))
        )
        prof['test_trader_count'] = sum(
            1 for t in traders
            if isinstance(t, dict) and t.get('is_test')
        )
        return prof

    @staticmethod
    def _validate_trader_uin(raw_uin) -> str:
        if not isinstance(raw_uin, (str, int)) or isinstance(raw_uin, bool):
            raise ValueError('TRADER_UIN_INVALID')
        uin = str(raw_uin).strip()
        if not uin:
            raise ValueError('TRADER_UIN_REQUIRED')
        if len(uin) > 128 or any(ch in uin for ch in ('\r', '\n', '\x00')):
            raise ValueError('TRADER_UIN_INVALID')
        return uin

    def update_own_identity(self, payload: dict) -> dict:
        if not isinstance(payload, dict):
            raise ValueError('OWN_IDENTITY_PAYLOAD_INVALID')
        with self._config_lock:
            backup = copy.deepcopy(self._own_identity)
            env_before = None
            env_changed = False
            try:
                merged = copy.deepcopy(self._own_identity)

                if 'canonical_name' in payload and payload['canonical_name'] is not None:
                    if not isinstance(payload['canonical_name'], str) or not payload['canonical_name'].strip():
                        raise ValueError('CANONICAL_NAME_INVALID')
                    merged['canonical_name'] = payload['canonical_name'].strip()

                str_list_fields = (
                    'org_aliases',
                    'external_lookalikes',
                    'peer_wealth_managers',
                    'external_institution_keywords',
                    'own_product_prefixes',
                    'own_managed_series',
                    'own_account_names',
                    'own_bot_uins',
                    'own_bot_name_patterns',
                )
                for field in str_list_fields:
                    if field in payload and payload[field] is not None:
                        val = payload[field]
                        if not isinstance(val, (list, tuple, set, str)):
                            raise ValueError(f'OWN_IDENTITY_FIELD_INVALID:{field}')
                        merged[field] = val

                for bfield in ('treat_active_test_traders_as_own', 'enable_test_mask_aliases'):
                    if bfield in payload and payload[bfield] is not None:
                        merged[bfield] = _parse_bool_flag(payload[bfield], bool(merged.get(bfield, True)))

                has_raw_traders = 'own_traders' in payload and payload['own_traders'] is not None
                has_raw_uins = 'own_trader_uins' in payload and payload['own_trader_uins'] is not None
                if has_raw_traders:
                    raw_traders = payload['own_traders']
                    if not isinstance(raw_traders, list):
                        raise ValueError('OWN_TRADERS_INVALID')
                    cleaned_traders: list[dict] = []
                    for item in raw_traders:
                        if isinstance(item, str):
                            u = self._validate_trader_uin(item)
                            cleaned_traders.append({'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True})
                        elif isinstance(item, dict):
                            u = self._validate_trader_uin(item.get('uin') if item.get('uin') is not None else (item.get('user_id') if item.get('user_id') is not None else item.get('id')))
                            cleaned_traders.append({
                                'uin': u,
                                'name': str(item.get('name') or item.get('trader_name') or '').strip(),
                                'note': str(item.get('note') or item.get('dept') or '').strip(),
                                'enabled': _parse_bool_flag(item.get('enabled'), True),
                                'is_test': _parse_bool_flag(item.get('is_test'), True),
                            })
                        else:
                            raise ValueError('OWN_TRADERS_INVALID')
                    merged['own_traders'] = cleaned_traders
                    merged['own_trader_uins'] = None

                if has_raw_uins:
                    raw_uins = payload['own_trader_uins']
                    if isinstance(raw_uins, str):
                        parsed_uins = [self._validate_trader_uin(x) for x in re.split(r'[,，;\n]+', raw_uins) if x.strip()]
                    elif isinstance(raw_uins, (list, tuple, set)):
                        parsed_uins = [self._validate_trader_uin(x) for x in raw_uins]
                    else:
                        raise ValueError('OWN_TRADER_UINS_INVALID')
                    if has_raw_traders:
                        merged['own_trader_uins'] = parsed_uins
                    else:
                        existing_by_uin = {
                            str(t.get('uin') or '').strip(): dict(t)
                            for t in (merged.get('own_traders') or [])
                            if isinstance(t, dict) and str(t.get('uin') or '').strip()
                        }
                        merged['own_traders'] = [
                            existing_by_uin.get(u, {'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True})
                            for u in dict.fromkeys(parsed_uins)
                        ]
                        merged['own_trader_uins'] = list(dict.fromkeys(parsed_uins))

                if 'add_trader' in payload and payload['add_trader'] is not None:
                    add_item = payload['add_trader']
                    if isinstance(add_item, str):
                        u = self._validate_trader_uin(add_item)
                        rec = {'uin': u, 'name': '', 'note': '', 'enabled': True, 'is_test': True}
                    elif isinstance(add_item, dict):
                        u = self._validate_trader_uin(add_item.get('uin') if add_item.get('uin') is not None else (add_item.get('user_id') if add_item.get('user_id') is not None else add_item.get('id')))
                        rec = {
                            'uin': u,
                            'name': str(add_item.get('name') or add_item.get('trader_name') or '').strip(),
                            'note': str(add_item.get('note') or add_item.get('dept') or '').strip(),
                            'enabled': _parse_bool_flag(add_item.get('enabled'), True),
                            'is_test': _parse_bool_flag(add_item.get('is_test'), True),
                        }
                    else:
                        raise ValueError('ADD_TRADER_INVALID')
                    traders_list = [dict(t) for t in (merged.get('own_traders') or []) if isinstance(t, dict)]
                    replaced = False
                    for idx, existing in enumerate(traders_list):
                        if str(existing.get('uin') or '').strip() == u:
                            traders_list[idx] = rec
                            replaced = True
                            break
                    if not replaced:
                        traders_list.append(rec)
                    merged['own_traders'] = traders_list
                    merged['own_trader_uins'] = None

                if 'remove_trader_uin' in payload and payload['remove_trader_uin'] is not None:
                    rm_uin = self._validate_trader_uin(payload['remove_trader_uin'])
                    merged['own_traders'] = [
                        dict(t) for t in (merged.get('own_traders') or [])
                        if isinstance(t, dict) and str(t.get('uin') or '').strip() != rm_uin
                    ]
                    merged['own_trader_uins'] = None

                normalized = normalize_identity_profile(merged)
                if len(normalized.get('own_traders') or []) > 500:
                    raise ValueError('OWN_TRADERS_LIMIT_EXCEEDED')
                for t in normalized.get('own_traders') or []:
                    self._validate_trader_uin(t.get('uin'))

                if len(json.dumps(self._for_workflow(normalized), ensure_ascii=False)) > 100_000:
                    raise ValueError('OWN_IDENTITY_DIFY_INPUT_TOO_LARGE')
                self._own_identity = normalized
                if payload.get('persist_env') and self.env_file_path:
                    if self.env_file_path.is_file():
                        env_before = self.env_file_path.read_bytes()
                    persist_env_updates(
                        self.env_file_path,
                        {
                            'OWN_TRADER_UINS': ','.join(self._own_identity.get('own_trader_uins') or []),
                            'OWN_INST_ALIASES': ','.join(self._own_identity.get('org_aliases') or []),
                            'OWN_PRODUCT_PREFIXES': ','.join(self._own_identity.get('own_product_prefixes') or []),
                            'OWN_ACCOUNT_NAMES': ','.join(self._own_identity.get('own_account_names') or []),
                            'OWN_BOT_UINS': ','.join(self._own_identity.get('own_bot_uins') or []),
                            'OWN_ENABLE_TEST_MASK_ALIASES': 'true' if self._own_identity.get('enable_test_mask_aliases') else 'false',
                            'OWN_TREAT_ACTIVE_TEST_TRADERS_AS_OWN': 'true' if self._own_identity.get('treat_active_test_traders_as_own') else 'false',
                        },
                    )
                    env_changed = True
                if self.db_store is not None:
                    self.db_store.save_config('own_identity', copy.deepcopy(self._own_identity))
            except Exception:
                self._own_identity = backup
                if env_changed:
                    if env_before is None:
                        self.env_file_path.unlink(missing_ok=True)
                    else:
                        _replace_env_file(self.env_file_path, env_before)
                raise
            return self.own_identity_snapshot()

    @contextmanager
    def _hold_sync_key_lock(self, key: str):
        """按消息键引用计数加锁（PERF-P1-5），避免固定分片哈希碰撞引起的假串行化。"""
        with self._sync_key_locks_guard:
            entry = self._sync_key_locks.get(key)
            if entry is None:
                entry = [threading.Lock(), 0]
                self._sync_key_locks[key] = entry
            entry[1] += 1
            key_lock = entry[0]
        try:
            with key_lock:
                yield
        finally:
            with self._sync_key_locks_guard:
                entry[1] -= 1
                if entry[1] <= 0 and self._sync_key_locks.get(key) is entry:
                    self._sync_key_locks.pop(key, None)

    def emit_repo_raw_message_once(
        self,
        raw_input: dict,
        *,
        session_id: str,
        session_epoch: str = '',
        seq_hint: int = 1,
    ) -> list[dict]:
        """向 `huaxia.repo.message` 即收即写采集端原始消息与引用段：
        - 心跳/通知/请求自动忽略；
        - 同一会话内同一 `message_id` 只下发一次；
        - 附件只保留 `file_id`，绝不下发文件字节；无业务对象同样下发。
        """
        item = build_repo_raw_message_mq_item(
            raw_input,
            session_id=session_id,
            session_epoch=session_epoch,
            message_seq_default=seq_hint,
        )
        if item is None:
            return []
        mid = str(item.get('message_id') or '').strip()
        dedup_key = (str(session_id), mid)
        with self._repo_raw_msg_cond:
            while dedup_key in self._repo_raw_msg_inflight:
                self._repo_raw_msg_cond.wait()
            if dedup_key in self._repo_raw_msg_emitted:
                return []
            self._repo_raw_msg_inflight.add(dedup_key)

        try:
            has_transport = bool(
                getattr(self.mq_publisher, 'kafka_producer', None) is not None
                or callable(getattr(self.mq_publisher, 'transport', None))
            )
            if self.db_store is not None and hasattr(self.db_store, 'find_repo_raw_message_outbox'):
                existing_raw = self.db_store.find_repo_raw_message_outbox(str(session_id), mid)
                if existing_raw is not None:
                    ex_st = str(existing_raw.get('status') or '')
                    if ex_st == 'published' or (not has_transport and ex_st in ('staged', 'pending')):
                        with self._repo_raw_msg_cond:
                            self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                        return []
                    if ex_st in ('pending', 'staged', 'retry_pending') and has_transport and hasattr(self.mq_publisher, 'publish_existing_record'):
                        retried = self.mq_publisher.publish_existing_record(existing_raw)
                        with self._repo_raw_msg_cond:
                            self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                        return [retried]
                    with self._repo_raw_msg_cond:
                        self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
                    return []

            recs = self.mq_publisher.enqueue_prebuilt_messages(
                domain='money_market',
                session_id=session_id,
                session_epoch=session_epoch,
                turn_no=max(1, int(seq_hint)),
                mq_messages=[item],
            )
            # 仅在成功落入持久 Outbox（或无 DB 模式下成功投递/暂存）后才登记内存去重，异常绝不污染去重表
            can_mark_emitted = bool(
                self.db_store is not None
                or not has_transport
                or (recs and str(recs[0].get('status') or '') == 'published')
            )
            if can_mark_emitted:
                with self._repo_raw_msg_cond:
                    self._put_lru(self._repo_raw_msg_emitted, dedup_key, True, 20_000)
            return recs
        finally:
            with self._repo_raw_msg_cond:
                self._repo_raw_msg_inflight.discard(dedup_key)
                self._repo_raw_msg_cond.notify_all()

    def _prepare_ingress_media(self, event, ev):
        """外部采集端可同时传文件编号和原件，存储与幂等只认经核验的内容摘要。"""
        if not ev['attachments'] or not isinstance(event.get('message'), list):
            return
        media = (seg.get('data') or {} for seg in event['message']
                 if seg['type'].strip().lower() in ('image', 'record', 'video', 'file'))
        for att, data in zip(ev['attachments'], media, strict=True):
            if 'data_base64' not in data:
                continue
            encoded = data['data_base64']
            if not isinstance(encoded, str) or not encoded.strip():
                raise FileUploadError('FILE_BASE64_INVALID')
            if len(encoded) > 4 * ((self.media_store.max_bytes + 2) // 3):
                raise FileUploadError('FILE_TOO_LARGE', 413)
            try:
                raw = base64.b64decode(encoded.strip(), validate=True)
            except ValueError:
                raise FileUploadError('FILE_BASE64_INVALID') from None
            expected = {att['file_id']} if att['file_id'] else set()
            for key in ('sha256', 'file_id'):
                ref = str(data.get(key) or '').strip().lower()
                digest = ref.removeprefix('sha256:')
                if re.fullmatch('[0-9a-f]{64}', digest):
                    expected.add(digest)
                elif ref and (key == 'sha256' or ref.startswith('sha256:')):
                    raise FileUploadError('FILE_SHA256_INVALID')
            if len(expected) > 1:
                raise FileUploadError('FILE_SHA256_MISMATCH')
            params = {'type': [att['type']], 'name': [att['name']], 'sha256': [next(iter(expected), '')],
                      'self_id': [ev['self_id']], 'message_id': [ev['message_id']]}
            if data.get('size') is not None:
                params['size'] = [str(data['size'])]
            saved = self.media_store.save(parse_upload('application/octet-stream', raw, params))
            # 原始 MQ 的 file_id 仍从 event 取采集端自有编号，不能回传文件字节。
            att['file_id'] = saved['file_id']
        ev['immutable_sha256'] = event_digest(ev)

    def _existing_ingress(self, body, ev, *, ordered=False):
        """兼容端补齐序号时仍核对原受理内容，路由和展示名不参与身份判定。"""
        sid, key = legacy_scope(body, ev)
        if self.db_store is not None:
            prior = self.db_store.find_ingress_receipt(key, sid, ev['message_id'],
                                                        native_key=ev['internal_message_id'])
        else:
            with self._repo_raw_msg_lock:
                prior = self._sync_receipts.get(key) or self._sync_receipts.get(ev['internal_message_id'])
        if not prior:
            return None
        if 'legacy_turn' in prior:
            # 旧版同步服务未登记收件号，但已提交的解析轮次不得被同号请求覆盖。
            old = prior['legacy_turn']
            # 旧版逐个取出非空 text 段后用换行拼接。新消息只走标准协议的拼接口径。
            parts = body.get('message')
            stored_text = ev['raw_text']
            if isinstance(parts, list):
                texts = [str((part.get('data') or {}).get('text') or '') for part in parts
                         if part['type'].strip().lower() == 'text']
                stored_text = '\n'.join(filter(None, texts)).strip() or stored_text
            matches = (
                old.get('raw_text') == stored_text
                and old.get('message_direction') == ev['direction']
                and str(old.get('sender_id')) == ev['user_id']
                and str(old.get('source_account_id')) == ev['self_id']
                and (old.get('reply_to_message_id') or '') == (ev.get('reply') or {}).get('id', '')
                and (body.get('time') is None or old.get('send_time_ms') == ev['time_ms'])
                and (ev['direction'] != 'sent' or old.get('counterparty_name') == ev['peer_id'])
            )
        elif 'legacy_raw' in prior:
            # 老版本 parse=0 可能只有原始 MQ。仅回查已保存的业务字段。
            raw = prior['legacy_raw']
            parts = raw.get('message') or []
            text = ''.join(str(p['data'].get('text') or '') for p in parts if p['type'] == 'text').strip()
            files = [(p['type'], p['data'].get('file_id')) for p in parts
                     if p['type'] in ('file', 'image', 'record', 'video')]
            reply = next((p['data'].get('id') for p in parts if p['type'] == 'reply'), None)
            matches = (
                text == ev['raw_text'] and reply == (ev.get('reply') or {}).get('id')
                and files == [(a['type'], a['file_id'] or a['ref']) for a in ev['attachments']]
                and all(str(raw.get(k)) == ev[k] for k in ('self_id', 'post_type', 'message_type', 'user_id'))
                and (body.get('time') is None or parse_time_ms(raw.get('time')) == ev['time_ms'])
            )
        elif prior.get('batch_id') == 'legacy-sync':
            stamp = ev['time_ms'] if prior['occurred_at_ms'] else 0
            matches = event_digest(ev, sequence=0, time_ms=stamp) == prior['immutable_sha256']
        else:
            sequence = ev['message_seq'] if ordered else prior['source_sequence']
            matches = event_digest(ev, sequence=sequence) == prior['immutable_sha256']
            if prior.get('status') == 'awaiting_file' and not matches:
                guard = prior.get('repair')
                if guard:
                    matches = repair_digest(ev, guard['missing'], sequence) == guard['digest']
                else:
                    # 老库没有缺件位置。仅当所有文件都待补，才可重建原摘要核对正文和顺序。
                    old_files = prior.get('required_file_ids') or []
                    if old_files and len(old_files) == len(ev['attachments']):
                        restored = [{**item, 'file_id': fid} for item, fid in zip(ev['attachments'], old_files)]
                        matches = event_digest({**ev, 'attachments': restored}, sequence=sequence) == prior['immutable_sha256']
        if not matches:
            raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
        return prior

    def _remember_sync(self, claim, domain, sid, stamp, *, status='processed', parse=True, source_id='legacy'):
        with self._repo_raw_msg_lock:
            self._put_lru(self._sync_receipts, claim[0], {
                'batch_id': 'legacy-sync', 'domain': domain, 'immutable_sha256': claim[1],
                'session_id': sid, 'occurred_at_ms': stamp, 'status': status, 'parse': parse, 'source_id': source_id,
            }, 20_000)

    def receive_collector_raw_message(
        self,
        body: dict,
        *,
        authed_source_id: str | None = None,
        parse: bool = True,
        manual_simulation: bool = False,
    ) -> tuple[int, dict]:
        """无序号的同步兼容入口。沿用原会话号、返回格式及资金原始流水先行约定。"""
        if not isinstance(body, dict):
            return 422, {'error': 'MESSAGE_OBJECT_REQUIRED'}
        if body.get('post_type') in ('meta_event', 'heartbeat', 'lifecycle', 'notice', 'request'):
            return 200, {'accepted': True, 'ignored': True, 'post_type': body['post_type']}
        own_id = self.active_identity_snapshot()
        event = legacy_event(body, epoch_ms_now(), identity_profile=own_id)
        ev = normalize_event(event, identity_profile=own_id)
        if authed_source_id and ev.get('collector_id') and authed_source_id != ev['collector_id']:
            raise PermissionError('COLLECTOR_ID_MISMATCH')
        self._prepare_ingress_media(event, ev)
        sid, key = legacy_scope(body, ev)
        if len(sid) > 180:
            return 422, {'error': 'SESSION_ID_INVALID'}
        with self._hold_sync_key_lock(key):
            prior = self._existing_ingress(body, ev)
            if prior and prior.get('status') == 'awaiting_file':
                # 补传时缺少序号也必须回原有序队列，否则后续消息永远越不过屏障。
                ev['collector_id'] = authed_source_id or ev.get('collector_id') or f"im:{ev['self_id']}"
                ack = self._admit_im_event(event, ev, sync_key=key, barrier=prior)
                return 200, {**ack, 'parsed': False, 'turn': None}
            return self._admit_sync_event(body, event, ev, sid, key, prior, authed_source_id, parse,
                                          manual_simulation=manual_simulation)

    def _admit_sync_event(self, body, event, ev, sid, key, prior, authed_source_id, parse, *, manual_simulation=False):
        """在同一条登记锁内重用首次的同步执行方式。数据库租约仍由写事务检查。"""
        if prior:
            domain = prior['domain']
            sid = prior.get('session_id') or sid
        else:
            domain = self.source_auth.resolve_domain(
                source_id=authed_source_id or str(body.get('source_id') or ''),
                source_account_id=ev['self_id'], explicit_domain=body.get('domain'), fallback_domain='money_market',
            )
        try:
            deal_rule = self._money_deal_rule(body) if domain == 'money_market' else None
        except ValueError:
            return 422, {'error': 'DEAL_CONDITION_RULE_INVALID'}
        mid = ev['message_id']
        ack = {'accepted': True, 'ignored': False, 'domain': domain, 'session_id': sid,
               'message_id': mid, 'raw_message_emitted': False, 'raw_mq_published': 0,
               'parsed': False, 'turn': None, 'duplicate': True}
        stamp = ev['time_ms'] if body.get('time') is not None else 0
        if prior:
            if prior.get('status') != 'sync_pending':
                return 200, ack
            if prior.get('source_id') != (authed_source_id or 'legacy'):
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            key = prior.get('message_id') or key
            stamp = prior['occurred_at_ms']
            parse = prior.get('parse', True)
            # 已写出的原始 MQ 和同步回执均按无序号入口的默认序号处理。
            ev = {**ev, 'message_seq': 1}
        digest = event_digest(ev, sequence=0, time_ms=stamp)
        if ev['attachments'] and self.im_atomic_file_check:
            if any(not a['file_id'] and not a['ref'] for a in ev['attachments']):
                return 422, {'error': 'ATTACHMENT_FILE_ID_REQUIRED'}
            _, failed = self._verify_attachments_list(ev['attachments'])
            if failed:
                raise ImAttachmentRollbackError(
                    failed, message_id=mid, session_id=sid, domain=domain, time_ms=ev['time_ms'],
                    message_seq=ev['message_seq'])
        if self.db_store is not None:
            try:
                claim = self.db_store.claim_sync_message(
                    key, digest, domain, sid, authed_source_id or 'legacy', time_ms=stamp,
                    native_key=ev['internal_message_id'], parse=parse)
            except MessageIdConflictError:
                raise
            except StorageConflictError as exc:
                if str(exc) == 'INGRESS_RECHECK':
                    winner = self._existing_ingress(body, ev)
                    if winner and winner.get('status') not in ('sync_pending', 'awaiting_file'):
                        return 200, {**ack, 'domain': winner['domain'], 'session_id': winner['session_id']}
                elif str(exc) != 'SYNC_MESSAGE_BUSY':
                    raise
                return 503, {'error': 'SYNC_MESSAGE_BUSY', 'retryable': True}
            if claim is None:
                return 200, ack
        else:
            claim = (key, digest)
            self._remember_sync(claim, domain, sid, stamp, status='sync_pending', parse=parse,
                                source_id=authed_source_id or 'legacy')
        # 手工模拟的数字身份绑定，原始消息须在校验通过后随本轮入库。
        raw_sender = body.get('sender') if isinstance(body.get('sender'), dict) else {}
        manual_pair = (
            manual_simulation and parse and domain == 'money_market' and ev['content_type'] != 'file'
            and not authed_source_id and not ev.get('collector_id') and ev['message_type'] == 'private'
            and body.get('session_id') == sid and body.get('conversation_id', sid) == sid
            and ev['post_type'] == 'message_sent' and ev['self_id'] == ev['user_id']
            and ev['self_id'] != ev['peer_id'] and str(body.get('self_id')) == ev['self_id']
            and str(body.get('target_id')) == ev['peer_id'] and str(body.get('user_id')) == ev['self_id']
            and all(re.fullmatch(r'[0-9]+', item) for item in (ev['self_id'], ev['peer_id']))
            and not any(body.get(k) for k in ('source_account_id', 'counterparty_id', 'peer_id', 'source_id',
                                              'collector_id', 'our_party', 'counterparty', 'our_trader_name',
                                              'counterparty_name', 'our_institution', 'counterparty_institution',
                                              'sender_org', 'receiver_org'))
            and not (raw_sender.get('org') or raw_sender.get('institution'))
            and str(raw_sender.get('user_id', ev['user_id'])) == ev['user_id']
            and not any(ev.get(k) for k in ('self_name', 'sender_name')) and not body.get('target_name')
        )
        try:
            raw_deliveries = self.emit_repo_raw_message_once(
                build_repo_raw_event(event, ev), session_id=sid, seq_hint=ev['message_seq'],
            ) if domain == 'money_market' and not manual_pair else []
            ack.update(duplicate=False, raw_message_emitted=bool(raw_deliveries),
                       raw_mq_published=len(raw_deliveries))
            if parse and ev['content_type'] != 'file':
                payload = build_dispatch_payload(ev, domain, identity_profile=self.active_identity_snapshot())
                if deal_rule:
                    payload['deal_condition_rule'] = deal_rule
                payload.update(session_id=sid, conversation_id=sid, message_id=mid, time=stamp or None,
                               our_party=ev['self_id'], counterparty=ev['peer_name'])
                if manual_pair:
                    payload['_manual_im_event'] = build_repo_raw_event(event, ev)
                if ev.get('reply'):
                    payload['reply_to_message_id'] = ev['reply']['id']
                    if payload.get('reply_snapshot'):
                        payload['reply_snapshot']['message_id'] = ev['reply']['id']
                ack.update(parsed=True, turn=self.parse_message(payload, sync_claim=claim))
                if manual_pair:
                    count = sum(r.get('route') == 'repo_raw_message' for r in ack['turn']['mq_deliveries'])
                    ack.update(raw_message_emitted=bool(count), raw_mq_published=count)
            elif self.db_store is not None:
                self.db_store.finish_sync_message(claim)
            else:
                self._remember_sync(claim, domain, sid, stamp)
        except Exception:
            if self.db_store is not None:
                # 已随业务提交的登记不能因后续推送或网络错误被改回未处理。
                self.db_store.finish_sync_message(claim, failed=True)
            raise
        return 200, ack

    def _bg_claim_and_parse_one(self, lock: threading.Lock, active_sessions: set[str]) -> bool:
        if self.db_store is None:
            return False
        now_mono = time.monotonic()
        with self._quota_pause_lock:
            paused_until = self._quota_paused_until
        if now_mono < paused_until:
            return False
        lease_ms = PARSE_LEASE_SECONDS * 1000
        with lock:
            claim = self.db_store.claim_next_queued_qidian_message(
                exclude_session_keys=tuple(active_sessions),
                lease_ms=lease_ms,
            )
            if claim is None:
                return False
            skey = f"{claim['domain']}::{claim['session_id']}"
            active_sessions.add(skey)
        try:
            disp = claim.get('dispatch_payload') or {}
            if not disp:
                raise ValueError('QUEUE_DISPATCH_PAYLOAD_MISSING')
            # 租约来自消费线程，不能由外部消息指定，也不进入消息内容。
            self._tls.queue_claim = claim
            try:
                with maintain_parse_lease(lambda: self.db_store.renew_queued_qidian_message(claim, lease_ms=lease_ms)):
                    self.parse_message(disp)
            finally:
                self._tls.queue_claim = None
            return True
        except ImAttachmentRollbackError as rbe:
            req_fids = [str(f.get('file_id') or '') for f in rbe.failed_files if f.get('file_id')]
            reason_s = 'ATTACHMENT_FILE_VERIFY_FAILED:' + ','.join(
                f"{f.get('file_id') or '?'}:{f.get('reason') or 'VERIFY_FAILED'}" for f in rbe.failed_files
            )
            self.logger.warning(
                '[ASYNC-PARSE-ROLLBACK] message_id=%s session=%s awaiting_file=%s',
                claim.get('message_id'),
                claim.get('session_id'),
                reason_s,
            )
            self.db_store.transition_claimed_to_awaiting_file(
                claim,
                required_file_ids=req_fids,
                reason=reason_s,
            )
            return True
        except Exception as exc:
            err_s = f'{type(exc).__name__}:{exc}'
            if is_dify_quota_exhausted(exc) or str(exc).strip() == DIFY_QUOTA_EXHAUSTED:
                pause_s = self._quota_pause_seconds
                with self._quota_pause_lock:
                    self._quota_paused_until = max(self._quota_paused_until, time.monotonic() + pause_s)
                self.logger.error(
                    '[ASYNC-PARSE-QUOTA] message_id=%s attempt=%s quota exhausted; requeuing with backoff and pausing consumer %.1fs: %s',
                    claim.get('message_id'),
                    claim.get('attempts'),
                    pause_s,
                    err_s,
                )
                # 单条消息原有的一分钟最短退避保留，长暂停不得再被普通重试上限截断。
                if not self.db_store.finish_queued_qidian_message(
                    claim, error=DIFY_QUOTA_EXHAUSTED, quota_pause_ms=max(60_000, int(pause_s * 1000)),
                ):
                    self.logger.warning('[ASYNC-PARSE-QUOTA] QUEUE_LEASE_LOST message_id=%s', claim['message_id'])
                return False
            self.logger.warning('[ASYNC-PARSE] message_id=%s attempt=%s failed: %s', claim.get('message_id'), claim.get('attempts'), err_s)
            if not self.db_store.finish_queued_qidian_message(claim, error=err_s):
                self.logger.warning('[ASYNC-PARSE] QUEUE_LEASE_LOST message_id=%s', claim['message_id'])
                return False
            return True
        finally:
            with lock:
                active_sessions.discard(skey)

    def _bg_claim_and_deliver_one(self, lock: threading.Lock, active_sessions: set[str]) -> bool:
        if self.db_store is None:
            return False
        with lock:
            claimed = self.db_store.claim_due_outbox_delivery(
                exclude_session_keys=tuple(active_sessions),
                lease_ms=max(10_000, self.pusher.timeout * 1000 + 10_000),
            )
            if claimed is None:
                return False
            skey = f"{claimed['domain']}::{claimed['session_id']}"
            active_sessions.add(skey)
        try:
            self.pusher.deliver_outbox_item(claimed)
            return True
        finally:
            with lock:
                active_sessions.discard(skey)

    def drain_async_queues(self, *, max_items: int = 200) -> dict:
        parsed_cnt = self._bg_coordinator.drain_parse(max_items=max_items)
        delivered_cnt = self._bg_coordinator.drain_deliver(max_items=max_items)
        return {'parsed': parsed_cnt, 'outbox_retried': delivered_cnt}

    @staticmethod
    def _put_lru(od: OrderedDict, key, value, max_size: int) -> None:
        od[key] = value
        od.move_to_end(key)
        while len(od) > max_size:
            od.popitem(last=False)

    def _rebuild_workflow_runtimes(self, *, sync_drivers: bool = False) -> None:
        with self._config_lock:
            for dom in ('spot_bond', 'money_market'):
                cfg = self._workflow_cfg[dom]
                if cfg['base_url']:
                    cfg['base_url'] = validate_outbound_http_url(cfg['base_url'], allow_empty=False).rstrip('/')
                self._dsl_executors[dom] = get_or_compile_dsl_executor(cfg['dsl_path'], domain=dom)
                if not self.llm_enabled:
                    self._dify_clients[dom] = None
                    continue
                mode = cfg['mode']
                has_remote = bool(cfg['base_url'] and cfg['api_key'])
                if mode == 'dify' and not has_remote:
                    raise ValueError(f'DIFY_MODE_REQUIRES_URL_AND_KEY:{dom}')
                if mode in ('auto', 'dify') and has_remote:
                    self._dify_clients[dom] = LiveDify118Client(
                        cfg['base_url'],
                        cfg['api_key'],
                        workflow_name=cfg['workflow_name'],
                        timeout=cfg['timeout'],
                        ca_file=self.ca_file,
                    )
                else:
                    self._dify_clients[dom] = None
            if sync_drivers:
                sp_drv = getattr(self, 'spot_parser_driver', None)
                sp_pipe = getattr(sp_drv, 'pipeline', None)
                if sp_pipe is not None:
                    if hasattr(sp_pipe, 'dify_client'):
                        sp_pipe.dify_client = self._dify_clients.get('spot_bond')
                    if hasattr(sp_pipe, 'spot_mode'):
                        sp_pipe.spot_mode = self._workflow_cfg['spot_bond']['mode']
                    if hasattr(sp_pipe, '_dsl_executor'):
                        sp_pipe._dsl_executor = self._dsl_executors.get('spot_bond')
                rp_drv = getattr(self, 'repo_parser_driver', None)
                rp_pipe = getattr(rp_drv, 'pipeline', None)
                if rp_pipe is not None:
                    if hasattr(rp_pipe, 'llm_client'):
                        rp_pipe.llm_client = self._dify_clients.get('money_market')
                    if hasattr(rp_pipe, 'money_mode'):
                        rp_pipe.money_mode = self._workflow_cfg['money_market']['mode']
                    if hasattr(rp_pipe, 'llm_enabled'):
                        rp_pipe.llm_enabled = self.llm_enabled
                    if hasattr(rp_pipe, 'rule_engine') and hasattr(rp_pipe.rule_engine, '_dsl_executor'):
                        rp_pipe.rule_engine._dsl_executor = self._dsl_executors.get('money_market')

    @property
    def spot_dify(self) -> LiveDify118Client | None:
        return self._dify_clients.get('spot_bond')

    @property
    def money_dify(self) -> LiveDify118Client | None:
        return self._dify_clients.get('money_market')

    def workflows_config_snapshot(self) -> dict:
        with self._config_lock:
            workflows = {}
            for dom in ('spot_bond', 'money_market'):
                cfg = self._workflow_cfg[dom]
                client = self._dify_clients.get(dom)
                dsl_exec = self._dsl_executors[dom]
                active_driver = 'dify-http' if (self.llm_enabled and client is not None) else 'dify-dsl'
                workflows[dom] = {
                    'domain': dom,
                    'mode': cfg['mode'],
                    'llm_enabled': self.llm_enabled,
                    'active_driver': active_driver,
                    'base_url': cfg['base_url'],
                    'api_key_configured': bool(cfg['api_key']),
                    'api_key_masked': mask_api_key(cfg['api_key']),
                    'workflow_name': cfg['workflow_name'],
                    'timeout': cfg['timeout'],
                    'dsl': dsl_exec.metadata(),
                }
            return {
                'engine_mode': self.engine_mode,
                'shared_dify': self.require_tester_dify,
                'llm_enabled': self.llm_enabled,
                'env_file': str(self.env_file_path) if self.env_file_path else '',
                'workflows': workflows,
                'spot_downstream_endpoints': self.pusher.stats_snapshot()['endpoints'],
            }

    @property
    def require_tester_dify(self):
        return (self.workflow_source or self)._require_tester_dify

    def _check_tester_switch(self, payload):
        """在锁外验证新应用。探测失败时保留原有客户端，且不向其他域转移配置。"""
        # 独立嵌入引擎不拥有测试台工作流管理权。仅对读取 tester.env 的私有实例执行联网探测。
        if not self._managed_tester:
            return None
        patches = payload.get('workflows') or {}
        if not isinstance(patches, dict):
            raise ValueError('TESTER_WORKFLOW_CONFIG_INVALID')
        if not self.require_tester_dify and not any(
            isinstance(patch, dict) and (patch.get('mode') == 'dify' or patch.get('api_key'))
            for patch in patches.values()
        ):
            return None
        if not _parse_bool_flag(payload.get('llm_enabled'), True):
            raise ValueError('TESTER_DIFY_REQUIRED')
        if payload.get('engine_mode') and _normalize_mode(str(payload.get('engine_mode')), self.engine_mode) == 'dsl':
            raise ValueError('TESTER_DIFY_REQUIRED')
        with self._config_lock:
            revisions = dict(self.workflow_revision)
            current = copy.deepcopy(self._workflow_cfg)
        for domain, cfg in current.items():
            patch = patches.get(domain)
            if not isinstance(patch, dict):
                continue
            new_url = str(patch.get('base_url', cfg['base_url']) or '').strip().rstrip('/')
            token = patch.get('api_key')
            if not new_url and not cfg['base_url'] and not token:
                continue
            if _normalize_mode(patch.get('mode'), cfg['mode']) == 'dsl':
                raise ValueError('TESTER_DIFY_REQUIRED')
            if (new_url == cfg['base_url'] and token is None
                    and patch.get('workflow_name', cfg['workflow_name']) == cfg['workflow_name']):
                continue
            if not new_url or (token is not None and not str(token).strip()):
                raise ValueError('TESTER_DIFY_REQUIRED')
            if (new_url == current['money_market' if domain == 'spot_bond' else 'spot_bond']['base_url']
                    and token and token == current['money_market' if domain == 'spot_bond' else 'spot_bond']['api_key']):
                raise ValueError('TESTER_WORKFLOW_DOMAIN_MISMATCH')
            try:
                probe = self.probe_workflow({**patch, 'domain': domain})
                if not probe.get('ok') or not probe.get('dify_http_configured'):
                    raise ValueError('TESTER_WORKFLOW_PROBE_FAILED')
            except (RuntimeError, OSError, ValueError, http.client.HTTPException):
                raise ValueError('TESTER_WORKFLOW_PROBE_FAILED') from None
            # 流程允许在同一正式名称后添加版本说明，但不得误选其他域的应用。
            expected = str(probe.get('expected_workflow_name') or cfg.get('workflow_name') or '').strip()
            actual = str(probe.get('actual_workflow_name') or '').strip()
            if not probe.get('name_matched') and not (expected and actual.startswith(expected + ' ')):
                raise ValueError('TESTER_WORKFLOW_DOMAIN_MISMATCH')
        return revisions

    def update_workflows_config(self, payload: dict) -> dict:
        revisions = self._check_tester_switch(payload)
        with self._config_lock:
            if revisions is not None and revisions != self.workflow_revision:
                raise ValueError('TESTER_WORKFLOW_CONFIG_CHANGED')
            backup_mode = self.engine_mode
            backup_llm = self.llm_enabled
            backup_cfg = copy.deepcopy(self._workflow_cfg)
            env_before = None
            env_changed = False
            try:
                if 'llm_enabled' in payload and payload['llm_enabled'] is not None:
                    self.llm_enabled = _parse_bool_flag(payload['llm_enabled'], self.llm_enabled)
                if 'engine_mode' in payload and payload['engine_mode']:
                    self.engine_mode = _normalize_mode(str(payload['engine_mode']), self.engine_mode)
                wf_in = payload.get('workflows') or {}
                for dom in ('spot_bond', 'money_market'):
                    patch = wf_in.get(dom)
                    if not isinstance(patch, dict):
                        continue
                    cfg = self._workflow_cfg[dom]
                    old_origin = _url_origin_tuple(cfg['base_url'])
                    if 'mode' in patch and patch['mode']:
                        cfg['mode'] = _normalize_mode(str(patch['mode']), cfg['mode'])
                    explicit_new_real_key = False
                    if 'api_key' in patch and patch['api_key'] is not None:
                        new_key = str(patch['api_key']).strip()
                        # 允许前端传空字符串清空 Key，或传真实新 Key；忽略掩码占位符
                        if '...' not in new_key and not new_key.endswith('***'):
                            cfg['api_key'] = new_key
                            if new_key:
                                explicit_new_real_key = True
                    if 'base_url' in patch and patch['base_url'] is not None:
                        clean_url = validate_outbound_http_url(str(patch['base_url']), allow_empty=True).rstrip('/')
                        new_origin = _url_origin_tuple(clean_url)
                        if clean_url and new_origin != old_origin and not explicit_new_real_key:
                            # 目标主机变更但未同时传入真实新密钥时，严禁将旧主机密钥静默带往新主机
                            cfg['api_key'] = ''
                        cfg['base_url'] = clean_url
                    if 'workflow_name' in patch and patch['workflow_name'] is not None:
                        cfg['workflow_name'] = str(patch['workflow_name']).strip()
                    if 'dsl_path' in patch and patch['dsl_path']:
                        raw_dsl = str(patch['dsl_path'])
                        validate_dsl_path(raw_dsl)
                        cfg['dsl_path'] = raw_dsl.strip()
                    if 'timeout' in patch and patch['timeout']:
                        cfg['timeout'] = max(5, int(patch['timeout']))
                self._rebuild_workflow_runtimes(sync_drivers=True)

                if payload.get('persist_env') and self.env_file_path:
                    if self.env_file_path.is_file():
                        env_before = self.env_file_path.read_bytes()
                    sc = self._workflow_cfg['spot_bond']
                    mc = self._workflow_cfg['money_market']
                    persist_env_updates(
                        self.env_file_path,
                        {
                            'LLM_ENABLED': 'true' if self.llm_enabled else 'false',
                            'ENGINE_MODE': self.engine_mode,
                            'DIFY_SPOT_BOND_MODE': sc['mode'],
                            'DIFY_SPOT_BOND_BASE_URL': sc['base_url'],
                            'DIFY_SPOT_BOND_API_KEY': sc['api_key'],
                            'DIFY_SPOT_BOND_WORKFLOW_NAME': sc['workflow_name'],
                            'DIFY_SPOT_BOND_DSL_PATH': sc['dsl_path'],
                            'DIFY_SPOT_BOND_TIMEOUT_SECONDS': str(sc['timeout']),
                            'DIFY_MONEY_MODE': mc['mode'],
                            'DIFY_MONEY_BASE_URL': mc['base_url'],
                            'DIFY_MONEY_API_KEY': mc['api_key'],
                            'DIFY_MONEY_WORKFLOW_NAME': mc['workflow_name'],
                            'DIFY_MONEY_DSL_PATH': mc['dsl_path'],
                            'DIFY_MONEY_TIMEOUT_SECONDS': str(mc['timeout']),
                        },
                    )
                    env_changed = True
                if self.db_store is not None:
                    self.db_store.save_config('workflows_meta', {
                        'llm_enabled': self.llm_enabled,
                        'engine_mode': self.engine_mode,
                        'spot_mode': self._workflow_cfg['spot_bond']['mode'],
                        'money_mode': self._workflow_cfg['money_market']['mode'],
                        'updated_at': utc_now_iso(),
                    })
            except Exception:
                self.engine_mode = backup_mode
                self.llm_enabled = backup_llm
                self._workflow_cfg = backup_cfg
                self._rebuild_workflow_runtimes(sync_drivers=True)
                if env_changed:
                    if env_before is None:
                        self.env_file_path.unlink(missing_ok=True)
                    else:
                        _replace_env_file(self.env_file_path, env_before)
                raise

            if revisions is not None:
                self._require_tester_dify = True
            for domain, config in self._workflow_cfg.items():
                if backup_llm != self.llm_enabled or backup_cfg[domain] != config:
                    self.workflow_revision[domain] += 1
            self.logger.info('[CONFIG] workflows updated: %s', json.dumps(self.workflows_config_snapshot()['workflows'], ensure_ascii=False))
            snap_out = self.workflows_config_snapshot()
            return snap_out

    def probe_workflow(self, payload: dict) -> dict:
        dom = str(payload.get('domain') or 'spot_bond').strip().lower()
        if dom not in ('spot_bond', 'money_market'):
            raise ValueError(f'UNSUPPORTED_DOMAIN:{dom}')
        with self._config_lock:
            cfg = dict(self._workflow_cfg[dom])
            dsl_meta = self._dsl_executors[dom].metadata()

        raw_url_in = payload.get('base_url')
        raw_key = str(payload.get('api_key') if payload.get('api_key') is not None else '').strip()
        has_new_real_key = bool(raw_key and '...' not in raw_key and not raw_key.endswith('***'))

        if raw_url_in is not None and str(raw_url_in).strip() != '':
            base_url = validate_outbound_http_url(str(raw_url_in), allow_empty=False).rstrip('/')
            saved_origin = _url_origin_tuple(cfg['base_url'])
            req_origin = _url_origin_tuple(base_url)
            if req_origin != saved_origin and not has_new_real_key:
                raise ValueError('DIFY_PROBE_NEW_HOST_REQUIRES_API_KEY')
        elif raw_url_in is not None:
            # 校验可能混入的控制字符，空串回退使用已保存 base_url
            validate_outbound_http_url(str(raw_url_in), allow_empty=True)
            base_url = cfg['base_url']
        else:
            base_url = cfg['base_url']

        api_key = raw_key if has_new_real_key else cfg['api_key']
        wf_name = str(payload.get('workflow_name') if payload.get('workflow_name') is not None else cfg['workflow_name']).strip()

        if not base_url or not api_key:
            return {
                'domain': dom,
                'dify_http_configured': False,
                'dsl_ready': True,
                'message': f"未配置远端 Dify API Key，当前使用本地 Dify 1.18 DSL 实时节点引擎 ({dsl_meta['dsl_name']}@{dsl_meta['sha256'][:8]})",
                'dsl': dsl_meta,
            }
        client = LiveDify118Client(base_url, api_key, workflow_name=wf_name, timeout=15, ca_file=self.ca_file)
        info = client.probe_info()
        info['domain'] = dom
        info['dify_http_configured'] = True
        info['dsl'] = dsl_meta
        return info

    @staticmethod
    def _make_session_summary(sess: dict) -> dict:
        return {
            'domain': sess['domain'],
            'session_id': sess['session_id'],
            'our_party': sess['our_party'],
            'counterparty': sess['counterparty'],
            'turn_count': len(sess.get('turns') or ()),
            'created_at': sess['created_at'],
            'updated_at': sess['updated_at'],
        }

    @staticmethod
    def _make_session_detail(sess: dict) -> dict:
        return {
            'domain': sess['domain'],
            'session_id': sess['session_id'],
            'our_party': sess['our_party'],
            'counterparty': sess['counterparty'],
            'turn_count': len(sess.get('turns') or ()),
            'created_at': sess['created_at'],
            'updated_at': sess['updated_at'],
            'turns': copy.deepcopy(sess.get('turns') or []),
        }

    def _evict_idle_sessions_locked(self) -> list[tuple[str, str]]:
        """仅在持有 self._registry_lock 时调用：只淘汰 active_refs == 0 的最旧空闲会话，绝不淘汰在途/争用会话。"""
        if len(self._sessions) <= self._max_sessions:
            return []
        excess = len(self._sessions) - self._max_sessions
        to_remove: list[tuple[str, str]] = []
        for k, entry in self._sessions.items():
            if len(to_remove) >= excess:
                break
            if int(entry.get('active_refs', 0)) <= 0:
                to_remove.append(k)
        for k in to_remove:
            self._sessions.pop(k, None)
        return to_remove

    def _release_session_ref(self, sess: dict) -> None:
        evicted_keys: list[tuple[str, str]] = []
        with self._registry_lock:
            sess['active_refs'] = max(0, int(sess.get('active_refs', 0)) - 1)
            if len(self._sessions) > self._max_sessions:
                evicted_keys = self._evict_idle_sessions_locked()
        for ev_dom, ev_sid in evicted_keys:
            self._evict_dispatcher_session(ev_dom, ev_sid)

    @contextmanager
    def _hold_session_ref(
        self,
        domain: str,
        session_id: str,
        our_party: str = '我方',
        counterparty: str = '对手方',
    ):
        sess = self._get_or_create_session(
            domain,
            session_id,
            our_party=our_party,
            counterparty=counterparty,
            acquire_ref=True,
        )
        try:
            yield sess
        finally:
            self._release_session_ref(sess)

    @contextmanager
    def _hold_existing_session_ref(self, domain: str, session_id: str):
        with self._registry_lock:
            sess = self._sessions.get((domain, session_id))
            if sess is not None:
                sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
        try:
            yield sess
        finally:
            if sess is not None:
                self._release_session_ref(sess)

    def _get_or_create_session(
        self,
        domain: str,
        session_id: str,
        our_party: str = '我方',
        counterparty: str = '对手方',
        *,
        acquire_ref: bool = False,
    ) -> dict:
        key = (domain, session_id)
        with self._registry_lock:
            sess = self._sessions.get(key)
            if sess is not None:
                self._sessions.move_to_end(key)
                if acquire_ref:
                    sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
                return sess
        loaded_from_db = None
        if self.db_store is not None:
            loaded_from_db = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
        with self._registry_lock:
            sess = self._sessions.get(key)
            if sess is not None:
                self._sessions.move_to_end(key)
                if acquire_ref:
                    sess['active_refs'] = int(sess.get('active_refs', 0)) + 1
                return sess
            if loaded_from_db is not None:
                sess = {
                    **loaded_from_db,
                    'lock': threading.Lock(),
                    'active_refs': 1 if acquire_ref else 0,
                }
            else:
                sess = {
                    'domain': domain,
                    'session_id': session_id,
                    'our_party': our_party or '我方',
                    'counterparty': counterparty or '对手方',
                    'lock': threading.Lock(),
                    'active_refs': 1 if acquire_ref else 0,
                    'session_epoch': '',
                    'state': None,
                    'history': [],
                    'states_by_date': OrderedDict(),
                    'histories_by_date': OrderedDict(),
                    'turns': [],
                    'total_turns': 0,
                    'created_at': utc_now_iso(),
                    'updated_at': utc_now_iso(),
                }
            sess['_summary_snapshot'] = self._make_session_summary(sess)
            sess['_detail_snapshot'] = self._make_session_detail(sess)
            self._sessions[key] = sess
            evicted_keys = self._evict_idle_sessions_locked()
        # 会话 LRU 淘汰后同步释放调度器里该会话的锁表与审计明细（执行中/排队中的会话由调度器自行拒绝）。
        for ev_dom, ev_sid in evicted_keys:
            self._evict_dispatcher_session(ev_dom, ev_sid)
        return sess

    def _evict_dispatcher_session(self, domain: str, session_id: str) -> bool:
        dispatcher = getattr(self, '_dispatcher', None)
        evict = getattr(dispatcher, 'evict_session', None)
        if not callable(evict):
            return False
        evicted = False
        for key in (f'{domain}::{session_id}', f'tester::{domain}::{session_id}'):
            try:
                if evict(key):
                    evicted = True
            except Exception:  # noqa: BLE001 - 清理失败不能影响主流程
                pass
        return evicted

    def _lookup_sticky_session_domain(
        self, candidate_session_ids: list[str], *, im_order: tuple[int, int] | None = None,
        im_reply_id: str | None = None,
    ) -> str | None:
        """查询给定候选 session_id 在内存或数据库中已有的活跃会话域（优先有活跃询价的会话，其次最近更新会话）。"""
        hits: list[tuple[int, str, str]] = []
        if im_order is not None and self.db_store is not None:
            for sid in candidate_session_ids:
                queued_domain = self.db_store.lookup_im_domain(sid, im_order, im_reply_id)
                if queued_domain:
                    return queued_domain
        with self._registry_lock:
            for sid in candidate_session_ids:
                for dom in ('spot_bond', 'money_market'):
                    sess = self._sessions.get((dom, sid))
                    if sess is not None and int(sess.get('total_turns') or 0) > 0:
                        st = sess.get('state') if isinstance(sess.get('state'), dict) else {}
                        has_open = int(any(
                            isinstance(i, dict) and i.get('status') not in ('cancelled', 'filled', 'expired')
                            for i in (st.get('inquiries') or [])
                        ))
                        hits.append((has_open, str(sess.get('updated_at') or ''), dom))
        if not hits and self.db_store is not None:
            peek_active = getattr(self.db_store, 'peek_session_sticky_active', None)
            peek_meta = getattr(self.db_store, 'peek_session_sticky_meta', None)
            if callable(peek_active):
                raw_hits: list[tuple[int, str, str]] = []
                for sid in candidate_session_ids:
                    for dom in ('spot_bond', 'money_market'):
                        try:
                            active_flag = peek_active(dom, sid)
                        except Exception:
                            active_flag = None
                        if active_flag is not None:
                            raw_hits.append((1 if active_flag else 0, sid, dom))
                if len(raw_hits) > 1 and callable(peek_meta):
                    max_open = max(h[0] for h in raw_hits)
                    top_hits = [h for h in raw_hits if h[0] == max_open]
                    if len(top_hits) > 1:
                        for has_open, sid, dom in top_hits:
                            upd_ts = ''
                            try:
                                meta = peek_meta(dom, sid)
                                if isinstance(meta, dict):
                                    upd_ts = str(meta.get('updated_at') or '')
                            except Exception:
                                upd_ts = ''
                            hits.append((has_open, upd_ts, dom))
                    else:
                        hits.append((top_hits[0][0], '', top_hits[0][2]))
                else:
                    for has_open, _sid, dom in raw_hits:
                        hits.append((has_open, '', dom))
            else:
                for sid in candidate_session_ids:
                    for dom in ('spot_bond', 'money_market'):
                        try:
                            loaded = self.db_store.load_session(dom, sid, max_turns=1)
                        except Exception:
                            loaded = None
                        if loaded is not None and int(loaded.get('total_turns') or 0) > 0:
                            st = loaded.get('state') if isinstance(loaded.get('state'), dict) else {}
                            has_open = int(any(
                                isinstance(i, dict) and i.get('status') not in ('cancelled', 'filled', 'expired')
                                for i in (st.get('inquiries') or [])
                            ))
                            hits.append((has_open, str(loaded.get('updated_at') or ''), dom))
        if not hits:
            return None
        hits.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return hits[0][2]

    def decide_parser_route(
        self,
        *,
        explicit_parser: str | None = None,
        explicit_domain: str | None = None,
        collector_id: str | None = None,
        source_id: str | None = None,
        account_id: str | None = None,
        our_party: str | None = None,
        session_id: str | None = None,
        conversation_id: str | None = None,
        group_id: str | None = None,
        group_name: str | None = None,
        peer_id: str | None = None,
        peer_name: str | None = None,
        raw_text: str | None = None,
        fallback_domain: str | None = None,
        im_order: tuple[int, int] | None = None,
        im_reply_id: str | None = None,
    ) -> RouteDecision:
        """总控路由入口：同步结合席位静态路由表（含 DB `hx_collector_sources`）、会话粘性与内容分类器裁决 bond_parser / repo_parser。"""
        sa_snap = self.source_auth.routing_snapshot()
        src_doms = sa_snap.get('source_domains') or {}
        acc_doms = sa_snap.get('account_domains') or {}
        if src_doms or acc_doms:
            with self.parser_router._lock:
                for k, v in src_doms.items():
                    if k not in self.parser_router._collector_routes:
                        nt = normalize_parser_target(v)
                        if nt:
                            self.parser_router._collector_routes[k] = nt
                for k, v in acc_doms.items():
                    if k not in self.parser_router._account_routes:
                        nt = normalize_parser_target(v)
                        if nt:
                            self.parser_router._account_routes[k] = nt

        if self.db_store is not None and not explicit_parser and not (explicit_domain and str(explicit_domain).strip().lower() != 'auto'):
            for s_cand in (collector_id, source_id):
                if s_cand:
                    db_dom = self.db_store.get_collector_source_domain(str(s_cand))
                    if db_dom in ('spot_bond', 'money_market'):
                        return RouteDecision(
                            target_parser=DOMAIN_TO_PARSER[db_dom],
                            domain=db_dom,
                            matched_layer='L2_COLLECTOR',
                            reason=f'采集端 {s_cand} 命中数据库席位路由配置 -> {DOMAIN_TO_PARSER[db_dom]}',
                            collector_id=str(collector_id or source_id or 'direct'),
                            confidence=1.0,
                        )
        return self.parser_router.decide(
            explicit_parser=explicit_parser,
            explicit_domain=explicit_domain,
            collector_id=collector_id,
            source_id=source_id,
            account_id=account_id,
            our_party=our_party,
            session_id=session_id,
            conversation_id=conversation_id,
            group_id=group_id,
            group_name=group_name,
            peer_id=peer_id,
            peer_name=peer_name,
            raw_text=raw_text,
            fallback_domain=fallback_domain,
            session_lookup_fn=lambda ids: self._lookup_sticky_session_domain(
                ids, im_order=im_order, im_reply_id=im_reply_id,
            ),
        )

    def normalize_inbound_message(self, payload: dict) -> tuple[str, str, dict]:
        raw_dom_in = str(payload.get('domain') or '').strip().lower()
        raw_tp_in = payload.get('target_parser') if payload.get('target_parser') is not None else payload.get('parser')
        raw_cid_in = str(payload.get('collector_id') or payload.get('source_id') or '').strip() or None
        raw_txt_preview = str(payload.get('raw_text') if payload.get('raw_text') is not None else (payload.get('content') or '')).strip()
        raw_sid_preview = str(payload.get('session_id') or '').strip()
        raw_conv_preview = str(payload.get('conversation_id') or '').strip()
        raw_our_preview = str(payload.get('our_party') or payload.get('source_account_id') or '').strip() or None
        raw_peer_preview = str(payload.get('counterparty') or payload.get('counterparty_name') or '').strip() or None

        pre_decision = payload.get('route_decision') if isinstance(payload.get('route_decision'), dict) else None
        if raw_dom_in and raw_dom_in not in ('spot_bond', 'money_market', 'auto'):
            raise ValueError(f'UNSUPPORTED_DOMAIN:{raw_dom_in}')
        if raw_tp_in is not None and normalize_parser_target(raw_tp_in, allow_auto=True) is None:
            raise ValueError(f'UNSUPPORTED_PARSER_TARGET:{raw_tp_in}')

        if pre_decision and pre_decision.get('domain') in ('spot_bond', 'money_market'):
            domain = pre_decision['domain']
            if raw_dom_in in ('spot_bond', 'money_market') and raw_dom_in != domain:
                raise ValueError('PARSE_DOMAIN_CONFLICT')
        elif raw_dom_in == 'auto' or raw_tp_in is not None or (not raw_dom_in and raw_cid_in is not None):
            dec = self.decide_parser_route(
                explicit_parser=str(raw_tp_in) if raw_tp_in is not None else None,
                explicit_domain=raw_dom_in or None,
                collector_id=raw_cid_in,
                source_id=raw_cid_in,
                account_id=raw_our_preview,
                our_party=raw_our_preview,
                session_id=raw_sid_preview or raw_conv_preview or (build_session_pair_id(raw_our_preview, raw_peer_preview) if (raw_our_preview and raw_peer_preview) else None),
                conversation_id=raw_conv_preview or raw_sid_preview or None,
                peer_name=raw_peer_preview,
                raw_text=raw_txt_preview,
                fallback_domain='spot_bond',
            )
            domain = dec.domain
            pre_decision = dec.to_dict()
        else:
            domain = raw_dom_in or 'spot_bond'
            pre_decision = RouteDecision(
                target_parser=DOMAIN_TO_PARSER[domain],
                domain=domain,
                matched_layer='L1_EXPLICIT' if raw_dom_in else 'L7_DEFAULT',
                reason=f'请求指定 domain={domain} -> {DOMAIN_TO_PARSER[domain]}' if raw_dom_in else f'默认直连接口兜底 -> {DOMAIN_TO_PARSER[domain]}',
                collector_id=raw_cid_in or 'direct',
                confidence=1.0,
            ).to_dict()
        default_our = '华夏资金交易员' if domain == 'money_market' else '我方交易员'
        default_peer = '对手方资金台' if domain == 'money_market' else '对手方经纪商'
        trader = payload.get('our_trader_name')
        our_party = str(payload.get('our_party') or trader or payload.get('source_account_id') or default_our).strip() or default_our
        counterparty = str(payload.get('counterparty') or payload.get('counterparty_name') or default_peer).strip() or default_peer
        raw_sid = str(payload.get('session_id') or '').strip()
        raw_cid = str(payload.get('conversation_id') or '').strip()
        session_id = raw_sid or raw_cid
        if not session_id and self is not None and self.tester_sandbox:
            session_id = terminal_session_id(
                our_party, counterparty, str(payload.get('counterparty_institution') or '').strip(),
                str(payload.get('counterparty_type') or '').strip(),
            )
        if not session_id:
            session_id = build_session_pair_id(our_party, counterparty)
        conversation_id = raw_cid or session_id

        if self is not None and self.tester_sandbox:
            own_id = self.active_identity_snapshot()
        elif payload.get('identity_profile') is not None:
            own_id = SessionEngineHub._for_workflow(normalize_identity_profile(payload.get('identity_profile')))
        else:
            own_id = self.active_identity_snapshot() if self is not None else DEFAULT_OWN_IDENTITY_PROFILE
        # 明示了方向时先校验枚举，再使用交易员与机构配置确定身份。
        for key in ('role', 'message_role', 'message_direction'):
            if key not in payload or payload[key] is None:
                continue
            value = payload[key]
            if not isinstance(value, str) or (value.strip() and resolve_sender_party(
                    raw_role=value, our_party=our_party, counterparty=counterparty, profile=own_id,
            )[0] == 'unknown'):
                raise ValueError(f'MESSAGE_DIRECTION_INVALID:{str(value).strip()}')

        raw_role = str(
            payload.get('role')
            or payload.get('message_role')
            or payload.get('message_direction')
            or ''
        ).strip()
        explicit_party_role = str(payload.get('sender_party_role') or '').strip()
        im_sub_in = payload.get('im') if isinstance(payload.get('im'), dict) else {}
        eff_self_id = payload.get('self_id') or im_sub_in.get('self_id')
        eff_role_hint = (
            explicit_party_role
            if explicit_party_role.lower() in ('broker', '中介', '经纪', '经纪商', '货币中介')
            else (raw_role or explicit_party_role)
        )
        resolved_dir, resolved_party_role = resolve_sender_party(
            sender_id=payload.get('sender_id'),
            sender_name=payload.get('sender_name'),
            sender_org=payload.get('sender_org'),
            self_id=eff_self_id,
            raw_role=eff_role_hint,
            our_party=our_party,
            counterparty=counterparty,
            profile=own_id,
        )
        if resolved_dir == 'unknown':
            if raw_role:
                raise ValueError(f'MESSAGE_DIRECTION_INVALID:{raw_role}')
            direction = 'sent'
            sender_party_role = 'own_trader'
        else:
            direction = resolved_dir
            sender_party_role = (
                resolved_party_role
                if resolved_party_role != 'unknown'
                else ('own_trader' if direction == 'sent' else 'counterparty')
            )

        raw_ctype = str(payload.get('content_type') or 'text').strip().lower()
        if raw_ctype not in ('text', 'image', 'mixed', 'file'):
            raise ValueError(f'MESSAGE_CONTENT_TYPE_INVALID:{raw_ctype}')
        orig_imgs = payload.get('original_images') if isinstance(payload.get('original_images'), list) else []
        raw_text = str(payload.get('raw_text') if payload.get('raw_text') is not None else (payload.get('content') or ''))
        # 原始消息不做首尾裁剪。仅对全空白文本执行缺失校验。
        if not raw_text.strip():
            raw_text = ''
        if orig_imgs and raw_ctype == 'text':
            raw_ctype = 'mixed' if raw_text else 'image'
        if not raw_text and raw_ctype not in ('image', 'mixed', 'file'):
            raise ValueError('MESSAGE_CONTENT_EMPTY')

        if isinstance(payload.get('images_present'), bool):
            imgs_present = payload['images_present']
        elif orig_imgs:
            imgs_present = all(isinstance(im, dict) and im.get('status') == 'available' for im in orig_imgs)
        else:
            imgs_present = False

        mid = str(payload.get('message_id') or f'{domain}-{uuid.uuid4().hex[:12]}').strip()
        raw_send_ts = payload.get('sendTime')
        if raw_send_ts is None:
            raw_send_ts = payload.get('send_time')
        if raw_send_ts is None:
            raw_send_ts = payload.get('time')
        if payload.get('message_time'):
            msg_time = str(payload['message_time']).strip()
        elif raw_send_ts is not None and str(raw_send_ts).strip() != '':
            dt_send = parse_message_datetime(raw_send_ts)
            msg_time = dt_send.isoformat(timespec='milliseconds')
        else:
            msg_time = cst_now_iso()
        if self is not None and self.tester_sandbox:
            # 手填带时区的空格分隔时间和导入的 ISO 时间必须使用相同的北京时间交易日。
            try:
                msg_time = terminal_timestamp(msg_time)
            except (ValueError, OverflowError):
                raise ValueError('MESSAGE_TIME_INVALID') from None
        send_time_ms = format_epoch_ms(raw_send_ts if (raw_send_ts is not None and not payload.get('message_time')) else msg_time)
        conv_type = str(payload.get('conversation_type') or 'single')
        explicit_sender_name = str(payload.get('sender_name') or '').strip()
        if explicit_sender_name and (conv_type == 'group' or sender_party_role in ('own_bot', 'own_colleague', 'broker')):
            sender_name = explicit_sender_name
        else:
            sender_name = our_party if direction == 'sent' else counterparty
        supplied_sender_id = str(payload.get('sender_id') or '').strip()
        sender_id = supplied_sender_id or sender_name

        msg = {
            'message_id': mid,
            'source_account_id': our_party,
            'conversation_id': conversation_id,
            'conversation_type': conv_type,
            'sender_id': sender_id,
            'sender_name': sender_name,
            'sender_party_role': sender_party_role,
            'our_trader_name': our_party,
            'counterparty_name': counterparty,
            'message_direction': direction,
            'message_time': msg_time,
            'send_time_ms': send_time_ms,
            'content_type': raw_ctype,
            'raw_text': raw_text,
            'source_text_complete': True,
        }
        if domain == 'money_market' and conv_type in ('single', 'private') and not supplied_sender_id:
            msg['sender_id_is_display_name'] = True
        if own_id != DEFAULT_OWN_IDENTITY_PROFILE:
            msg['identity_profile'] = own_id
        if domain == 'spot_bond' and conv_type == 'single' and payload.get('preceding_private_messages'):
            context = private_context_rows(payload['preceding_private_messages'])
            if context:
                msg['preceding_private_messages'] = context
        for key in ('source_account_id', 'counterparty_id', 'counterparty_institution', 'counterparty_type',
                    'counterparty_remark', 'our_institution', 'sender_org', 'receiver_org'):
            value = payload.get(key)
            if isinstance(value, (str, int)) and not isinstance(value, bool) and str(value).strip():
                msg[key] = str(value).strip()
        if domain == 'money_market':
            rule = SessionEngineHub._money_deal_rule(self, payload)
            if rule:
                msg['deal_condition_rule'] = rule
        if imgs_present or raw_ctype in ('image', 'mixed') or 'images_present' in payload:
            msg['images_present'] = bool(imgs_present)
        if payload.get('ocr_output'):
            msg['ocr_output'] = str(payload['ocr_output'])
        if payload.get('reply_to_message_id') or payload.get('replyToMessageId'):
            msg['reply_to_message_id'] = str(payload.get('reply_to_message_id') or payload.get('replyToMessageId')).strip()
        if payload.get('reply_reference') is not None:
            msg['reply_reference'] = payload['reply_reference']
        if domain == 'money_market':
            if 'withdrawn_message_id' in payload:
                from huaxia.message_scope import _SCOPE_WITHDRAWN
                withdrawn = payload['withdrawn_message_id']
                if not isinstance(withdrawn, str) or not withdrawn.strip():
                    raise ValueError('MONEY_REFERENCE_INVALID')
                if _SCOPE_WITHDRAWN.match(msg['raw_text']):
                    msg['withdrawn_message_id'] = withdrawn.strip()
            for name in ('target_quote_id', 'reference_conversation_id', 'reference_source_account_id',
                         'reference_counterparty_id',
                         'target_record_id', 'collateral_record_id'):
                if name in payload:
                    if not isinstance(payload[name], str) or not payload[name].strip():
                        raise ValueError('MONEY_REFERENCE_INVALID')
                    msg[name] = payload[name].strip()
            if (msg.get('target_record_id') and msg.get('collateral_record_id')
                    and msg['target_record_id'] != msg['collateral_record_id']):
                raise ValueError('MONEY_REFERENCE_INVALID')
            if 'list_revision' in payload:
                if type(payload['list_revision']) is not int or payload['list_revision'] < 1:
                    raise ValueError('MONEY_REFERENCE_INVALID')
                msg['list_revision'] = payload['list_revision']
            if 'target_ordinal' in payload:
                if type(payload['target_ordinal']) is not int or payload['target_ordinal'] < 1:
                    raise ValueError('MONEY_TARGET_ORDINAL_INVALID')
                msg['target_ordinal'] = payload['target_ordinal']
        snap = payload.get('reply_snapshot')
        if snap is not None:
            if not isinstance(snap, dict):
                raise ValueError('REPLY_SNAPSHOT_INVALID')
            snap_text = snap.get('raw_text', '')
            if not isinstance(snap_text, str) or len(snap_text) > 16000:
                raise ValueError('REPLY_SNAPSHOT_TEXT_INVALID')
            snap_type = snap.get('content_type') or 'text'
            if snap_type not in ('text', 'image', 'mixed'):
                raise ValueError('REPLY_SNAPSHOT_TYPE_INVALID')
            snap_dir = snap.get('message_direction') or ''
            if snap_dir not in ('', 'sent', 'received'):
                raise ValueError('REPLY_SNAPSHOT_DIRECTION_INVALID')
            msg['reply_snapshot'] = {
                'message_id': str(snap.get('message_id') or '').strip(),
                'raw_text': snap_text,
                'content_type': snap_type,
                'message_direction': snap_dir,
                'message_time': str(snap.get('message_time') or ''),
            }
            for key in ('source_account_id', 'conversation_id', 'sender_id', 'counterparty_id'):
                if snap.get(key) is not None:
                    msg['reply_snapshot'][key] = str(snap[key]).strip()
            for key in ('text', 'source_raw_text', 'status', 'target_quote_id'):
                value = snap.get(key)
                if value is None:
                    continue
                if not isinstance(value, str) or len(value) > 16000:
                    raise ValueError('REPLY_SNAPSHOT_INVALID')
                msg['reply_snapshot'][key] = value.strip().lower() if key == 'status' else value
            if snap.get('target_ordinal') is not None:
                if type(snap['target_ordinal']) is not int or snap['target_ordinal'] < 1:
                    raise ValueError('REPLY_SNAPSHOT_INVALID')
                msg['reply_snapshot']['target_ordinal'] = snap['target_ordinal']
        vision = payload.get('vision')
        if vision is not None:
            if vision not in ('on', 'off', 'auto'):
                raise ValueError('VISION_MODE_INVALID')
            msg['vision'] = vision
        if isinstance(payload.get('source_sequence'), int) and not isinstance(payload.get('source_sequence'), bool):
            msg['source_sequence'] = payload['source_sequence']
        if isinstance(payload.get('source_text_complete'), bool):
            msg['source_text_complete'] = payload['source_text_complete']
        if isinstance(payload.get('attachments'), list):
            msg['attachments'] = [
                {
                    k: a.get(k)
                    for k in ('type', 'file_id', 'sha256', 'name', 'mime', 'size', 'status', 'verified')
                    if a.get(k) is not None
                }
                for a in payload['attachments'] if isinstance(a, dict)
            ]
        if isinstance(payload.get('im'), dict):
            msg['im'] = dict(payload['im'])
            if domain == 'spot_bond' and msg['im'].get('self_id') and msg['im'].get('peer_id'):
                msg['source_account_id'] = str(msg['im']['self_id'])
                msg['counterparty_id'] = str(msg['im']['peer_id'])
        # 离线标准化没有会话可绑定，沿用上方原生 IM 标识。实际接收须在批次合并前校验所有别名。
        if self is not None and conv_type != 'group':
            for field, alias in (('source_account_id', 'self_id'), ('counterparty_id', 'peer_id')):
                ids = {
                    str(value).strip() for value in (payload.get(field), payload.get(alias), im_sub_in.get(alias))
                    if isinstance(value, (str, int)) and not isinstance(value, bool) and str(value).strip()
                }
                if len(ids) > 1:
                    raise ValueError('SESSION_IDENTITY_CONFLICT')
                if ids:
                    msg[field] = ids.pop()
        if raw_cid_in:
            msg['collector_id'] = raw_cid_in
        if pre_decision is not None:
            msg['route_decision'] = pre_decision
        return domain, session_id, msg

    _extract_available_images = staticmethod(available_images)
    _effective_ocr_message = staticmethod(effective_ocr_message)

    def release_replay_session(self, domain: str, session_id: str) -> None:
        if self.replay_scope is None:
            return
        with self._registry_lock:
            key = (domain, session_id)
            session = self._sessions.get(key)
            if session is not None and not session.get('active_refs'):
                del self._sessions[key]

    def new_replay_engine(self):
        if not self.tester_sandbox and public_routes_only():
            raise RuntimeError('PRIVATE_TESTER_REQUIRED')
        # 每批持有独立会话和状态。共享只读实体服务、当前工作流与本方身份，不建业务库、后台线程或下游。
        return SessionEngineHub(
            tester_sandbox=True, workflow_source=self, es_service=self.es_service,
            max_sessions=50_000, max_turns_per_session=8, media_store=self.media_store,
            source_auth=SourceAuthRegistry(), parser_router=ParserMasterRouter(),
            kafka_bootstrap_servers='', spot_engine_driver='auto', repo_engine_driver='auto',
            logger=self.logger, llm_enabled=True,
            start_background_workers=False, replay_mode=True,
        )

    def _workflow_inputs(self, domain, client, message, history):
        if not isinstance(client, LiveDify118Client):
            return {}
        master = workflow_candidates(self.business_es_service, domain, message, history)
        return {'master_data': master} if master else {}

    def _backfill_legacy_dify_output(
        self,
        domain: str,
        message: dict,
        prev_state: dict | None,
        parsed: dict,
        proof: dict,
    ) -> None:
        """兼容行内尚未更新工作流的既有 Dify 1.18 应用（如 R2）：仅当远端响应缺省 business_rows 时在宿主侧补投影，
        若远端已返回 business_rows（含畸形值）则原样交由 validate_tester_result 严格校验。"""
        if not isinstance(parsed, dict) or 'business_rows' in parsed:
            return
        state_obj = parsed.get('state')
        blocked = parsed.get('processing_status') == 'security_blocked'
        if domain == 'spot_bond':
            if isinstance(state_obj, dict):
                state_obj.setdefault('deals', [])
            if blocked:
                parsed['business_rows'] = []
            else:
                from huaxia.bond_parser.business_view import build_bond_business_rows

                parsed['business_rows'] = build_bond_business_rows(
                    parsed,
                    message=message,
                    review_flags=parsed.get('issues') or [],
                )
            return
        if domain == 'money_market':
            if blocked:
                parsed['business_rows'] = []
                parsed.setdefault('money_rows', [])
                parsed.setdefault('money_row_links', [])
                return
            eff_msg = self._effective_ocr_message(message, parsed)
            if isinstance(state_obj, dict):
                if not parsed.get('deals_synced') and 'deals' not in state_obj:
                    from huaxia.repo_parser.rules import sync_repo_deals

                    day = money_write_day(message, prev_state, state_obj)
                    previous = prev_state or {}
                    if day != _scope_date(message):
                        previous = previous.get('_reference_state') or {}
                    sync_repo_deals(
                        state_obj,
                        parsed,
                        eff_msg,
                        prev_deals=copy.deepcopy(previous.get('deals') or []),
                        prev_deal_seq=int(previous.get('deal_seq') or 0),
                        deal_condition_rule=self._money_deal_rule(eff_msg),
                    )
                state_obj.setdefault('deals', [])
            if 'money_rows' not in parsed or 'money_row_links' not in parsed:
                from huaxia.repo_parser.money_rows import project_money_workflow_rows

                project_money_workflow_rows(
                    eff_msg,
                    parsed,
                    es_resolved=parsed.get('es_entity_recognitions') or {},
                    fast_path=not workflow_used_model(parsed, proof),
                )
            parsed.setdefault('business_rows', [])

    def _record_workflow_path(self, domain: str, message: dict, parsed: dict, proof: dict) -> None:
        if self.replay_scope is not None:
            self.replay_scope.accept(proof)
        if self.require_tester_dify or self.replay_scope is not None:
            try:
                validate_tester_result(domain, message, parsed, proof)
            except RuntimeError as exc:
                exc.workflow_id = proof.get('workflow_id')
                exc.run_id = proof.get('workflow_run_id')
                raise
        fast = not workflow_used_model(parsed, proof)
        self._tls.last_parser_meta = {
            'fast_path': fast,
            'business_rows': parsed.get('business_rows'),
            'review_flags': parsed.get('review_flags') or [],
            'authoritative': self.require_tester_dify or bool(proof.get('workflow_id')) or 'business_rows' in parsed,
            'parser_trace': {
                'driver': 'dify-http', 'fast_path': fast, 'total_tokens': proof.get('total_tokens'),
                'workflow_run_id': proof.get('workflow_run_id'), 'workflow_id': proof.get('workflow_id'),
                'workflow_attempts': [
                    {k: entry.get(k) for k in ('attempt', 'status', 'workflow_run_id') if k in entry}
                    for entry in proof.get('attempts') or [] if isinstance(entry, dict)
                ],
            },
        }

    def _run_spot_engine(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        *,
        image_paths: list[dict] | None = None,
        verified_files: list[dict] | None = None,
        llm_enabled_override: bool | None = None,
    ) -> tuple[dict, str]:
        src = self.workflow_source or self
        with src._config_lock:
            eff_llm = src.llm_enabled if llm_enabled_override is None else (src.llm_enabled and bool(llm_enabled_override))
            spot_mode = src._workflow_cfg['spot_bond']['mode']
            client = src._dify_clients.get('spot_bond') if eff_llm else None
            if self.replay_scope is not None:
                self.replay_scope.check_config(src, 'spot_bond')
            if self.require_tester_dify and client is None:
                raise RuntimeError('TESTER_DIFY_REQUIRED')
            dsl_exec = src._dsl_executors['spot_bond']
            spot_drv = self.spot_engine_driver
            sp_driver = self.spot_parser_driver
        self._last_dispatched_files = list(verified_files or [])
        self._tls.last_parser_meta = None

        use_bond_parser = spot_drv in ('msg_parser', 'bond_parser') or (
            spot_drv == 'auto' and not self.tester_sandbox
            and bool((os.environ.get('BOND_PARSER_URL') or os.environ.get('BOND_PARSER_DRIVER') or '').strip())
        )
        if use_bond_parser:
            if sp_driver is None:
                from huaxia.bond_parser import build_bond_parser_driver
                sp_driver = build_bond_parser_driver(fuzzy_service=self.business_es_service)
                self.spot_parser_driver = sp_driver
            opts = {'_reference_prepared': True} if eff_llm else {
                '_reference_prepared': True,
                'llm_enabled': False,
                'llm_policy': {k: 'off' for k in ('residual_slots', 'speech_act', 'quote_residual', 'vision', 'review')},
            }
            image_args = {'image_paths': image_paths} if eff_llm and image_paths else {}
            mp_resp = sp_driver.parse(dict(message), prev_state or {}, history[-16:], options=opts, **image_args)
            raw_pt = getattr(mp_resp, 'parser_trace', None)
            trace = raw_pt.to_dict() if hasattr(raw_pt, 'to_dict') else dict(raw_pt or {})
            flags = [f if isinstance(f, dict) else f.to_dict() for f in (mp_resp.review_flags or [])]
            rev_status = 'pending' if getattr(mp_resp, 'review_pending', False) else ('flagged' if flags else '')
            if hasattr(mp_resp, 'engine_out') and isinstance(mp_resp.engine_out, dict):
                engine_out = dict(mp_resp.engine_out)
                exec_tag = str(getattr(mp_resp, 'exec_tag', '') or f"msg-parser:{trace.get('driver', 'embedded')}:{trace.get('rule_version', 'spot-rules-2.0')}")
            else:
                engine_out = dict(mp_resp.result)
                engine_out['state'] = mp_resp.state
                drv_mode = str(trace.get('driver') or getattr(sp_driver, 'mode', 'embedded'))
                rule_ver = str(trace.get('rule_version') or 'spot-rules-2.0')
                exec_tag = str(getattr(mp_resp, 'exec_tag', '') or f'msg-parser:{drv_mode}:{rule_ver}')
            self._tls.last_parser_meta = {
                'service': 'bond_parser',
                'parser_trace': trace,
                'review_flags': flags,
                'review_status': rev_status,
                'fast_path': bool(trace.get('fast_path', True)),
                'business_rows': getattr(mp_resp, 'business_rows', None),
                'mq_messages': getattr(mp_resp, 'mq_messages', None),
                'es_resolved': getattr(mp_resp, 'es_resolved', None),
            }
            return engine_out, exec_tag

        if spot_drv != 'dsl' and client is not None:
            try:
                self.tester_jobs.phase('dify')
                parsed, proof = client.parse(
                    message, prev_state or {}, history[-16:], image_paths=image_paths,
                    **self._workflow_inputs('spot_bond', client, message, history[-16:]),
                )
                self.tester_jobs.phase('engine')
                if isinstance(client, LiveDify118Client):
                    self._backfill_legacy_dify_output('spot_bond', message, prev_state, parsed, proof)
                self._record_workflow_path('spot_bond', message, parsed, proof)
                return parsed, f"dify-http:{proof.get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, RuntimeError) as exc:
                if (is_dify_quota_exhausted(exc) or str(exc).strip() == DIFY_QUOTA_EXHAUSTED
                        or self.tester_sandbox or spot_mode == 'dify' or spot_drv == 'dify_legacy'):
                    raise
                self.logger.warning('[SPOT-FALLBACK] Dify HTTP failed (%s), falling back to deterministic DSL rules', exc)
        return dsl_exec.execute_spot_bond(message, prev_state, history)

    def _uses_repo_parser(self):
        return self.repo_engine_driver == 'repo_parser' or (
            self.repo_engine_driver == 'auto' and not self.tester_sandbox
            and bool((os.environ.get('REPO_PARSER_URL') or os.environ.get('REPO_PARSER_DRIVER') or '').strip())
        )

    def _run_money_engine(
        self,
        message: dict,
        prev_state: dict | None,
        history: list[dict],
        *,
        image_paths: list[dict] | None = None,
        verified_files: list[dict] | None = None,
        llm_enabled_override: bool | None = None,
    ) -> tuple[dict, str]:
        src = self.workflow_source or self
        with src._config_lock:
            eff_llm = src.llm_enabled if llm_enabled_override is None else (src.llm_enabled and bool(llm_enabled_override))
            money_mode = src._workflow_cfg['money_market']['mode']
            client = src._dify_clients.get('money_market') if eff_llm else None
            if self.replay_scope is not None:
                self.replay_scope.check_config(src, 'money_market')
            if self.require_tester_dify and client is None:
                raise RuntimeError('TESTER_DIFY_REQUIRED')
            dsl_exec = src._dsl_executors['money_market']
            repo_drv = self.repo_engine_driver
            rp_driver = self.repo_parser_driver
        self._last_dispatched_files = list(verified_files or [])
        self._tls.last_parser_meta = None

        if self._uses_repo_parser():
            if rp_driver is None:
                from huaxia.repo_parser import build_repo_parser_driver
                rp_driver = build_repo_parser_driver(fuzzy_service=self.business_es_service)
                self.repo_parser_driver = rp_driver
            opts = {'llm_enabled': bool(eff_llm)}
            image_args = {'image_paths': image_paths} if eff_llm and image_paths else {}
            rp_resp = rp_driver.parse(message, prev_state or {}, history[-16:], options=opts, **image_args)
            raw_rpt = getattr(rp_resp, 'parser_trace', None)
            trace = raw_rpt.to_dict() if hasattr(raw_rpt, 'to_dict') else dict(raw_rpt or {})
            flags = [f if isinstance(f, dict) else f.to_dict() for f in (rp_resp.review_flags or [])]
            rev_status = 'flagged' if flags else ''
            engine_out = dict(rp_resp.result)
            engine_out['state'] = rp_resp.state
            drv_mode = str(trace.get('driver') or getattr(rp_driver, 'mode', 'embedded'))
            rule_ver = str(trace.get('rule_version') or 'repo-rules-2.0')
            exec_tag = str(getattr(rp_resp, 'exec_tag', '') or f'repo-parser:{drv_mode}:{rule_ver}')
            self._tls.last_parser_meta = {
                'service': 'repo_parser',
                'parser_trace': trace,
                'review_flags': flags,
                'review_status': rev_status,
                'fast_path': bool(trace.get('fast_path', True)),
                'business_rows': getattr(rp_resp, 'business_rows', None),
                'mq_messages': getattr(rp_resp, 'mq_messages', None),
                'es_resolved': getattr(rp_resp, 'es_resolved', None),
            }
            return engine_out, exec_tag

        dify_prev_state = (
            {k: v for k, v in prev_state.items() if k != '_repo_mq_ledger'}
            if isinstance(prev_state, dict)
            else {}
        )
        if repo_drv != 'dsl' and client is not None:
            try:
                self.tester_jobs.phase('dify')
                parsed, proof = client.parse(
                    message, dify_prev_state, history[-16:], image_paths=image_paths,
                    **self._workflow_inputs('money_market', client, message, history[-16:]),
                )
                self.tester_jobs.phase('engine')
                if isinstance(client, LiveDify118Client):
                    self._backfill_legacy_dify_output('money_market', message, prev_state, parsed, proof)
                # 正式工作流已决定目标和成交状态。换版后不再用宿主里旧规则重新归约。
                self._record_workflow_path('money_market', message, parsed, proof)
                return parsed, f"dify-http:{proof.get('workflow_run_id', '')}"
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError, RuntimeError) as exc:
                if (is_dify_quota_exhausted(exc) or str(exc).strip() == DIFY_QUOTA_EXHAUSTED
                        or self.tester_sandbox or money_mode == 'dify' or repo_drv == 'dify_legacy'):
                    raise
                self.logger.warning('[MONEY-FALLBACK] Dify HTTP failed (%s), falling back to deterministic DSL rules', exc)
        out_res, out_tag = dsl_exec.execute_money_market(message, prev_state, history)
        if (isinstance(out_res.get('state'), dict) and not out_res.get('deals_synced')
                and out_res.get('processing_status') != 'security_blocked'):
            from huaxia.repo_parser.rules import sync_repo_deals
            day = money_write_day(message, prev_state, out_res['state'])
            previous = prev_state or {}
            if day != _scope_date(message):
                previous = previous['_reference_state']
            eff_dsl_msg = self._effective_ocr_message(message, out_res)
            sync_repo_deals(out_res['state'], out_res, eff_dsl_msg, prev_deals=copy.deepcopy(previous.get('deals') or []),
                            prev_deal_seq=int(previous.get('deal_seq') or 0),
                            deal_condition_rule=self._money_deal_rule(eff_dsl_msg))
        return out_res, out_tag

    def _money_deal_rule(self, msg) -> str | None:
        """成交条件规则以本条消息为准，否则取本引擎（或共享工作流来源）配置；不得回落到进程环境默认值。"""
        rule = validate_deal_condition_rule(msg.get('deal_condition_rule') if isinstance(msg, dict) else None)
        if not rule and self is not None:
            rule = validate_deal_condition_rule((self.workflow_source or self).deal_condition_rule)
        return rule or None

    @staticmethod
    def _is_qidian_pair(sess: dict, message: dict) -> bool:
        """企点旧批次以账号和会话号配对，群聊标志逐条传入。"""
        return bool(
            message.get('collector_id') and not message.get('im')
            and message.get('source_account_id') == message.get('our_trader_name')
            and message.get('conversation_id') == message.get('counterparty_name')
            and sess['session_id'] == build_session_pair_id(message['source_account_id'], message['conversation_id'])
        )

    @staticmethod
    def _bind_private_session(sess: dict, message: dict, payload: dict, *, manual_pair=False) -> None:
        """仅在已锁定并刷新会话后绑定身份，先核验明确值，再补齐省略值。"""
        previous = next((turn['message'] for turn in reversed(sess['turns'])
                         if sess['domain'] != 'money_market' or not rejected_reference(turn.get('engine_result') or {})), {})
        if not sess['total_turns'] or (not previous and not sess.get('state')
                                      and sess['total_turns'] == len(sess['turns'])):
            sess.update(our_party=message['our_trader_name'], counterparty=message['counterparty_name'])
            # 只标记静态页面生成、尚未带账号的显示名会话。已有明确账号即使与显示名相同也不能换号。
            ours, peer = sess['our_party'], sess['counterparty']
            sess['_manual_display_only'] = (
                sess['domain'] == 'money_market' and message['conversation_type'] == 'single'
                and re.fullmatch(r'static-[0-9a-f]{32}', message['message_id']) is not None
                and ours != peer and all(re.search(r'[\u3400-\u9fff]', name) for name in (ours, peer))
                and payload.get('our_party') == ours and payload.get('counterparty') == peer
                and sess['session_id'] == message['conversation_id'] == terminal_session_id(ours, peer)
                and not any(payload.get(k) for k in ('source_account_id', 'counterparty_id', 'self_id', 'peer_id', 'sender_id',
                                                     'collector_id', 'source_id', 'im', 'our_institution',
                                                     'counterparty_institution', 'sender_org', 'receiver_org'))
            )
            return
        previous_group = previous.get('conversation_type') == 'group'
        is_group = message.get('conversation_type') == 'group'
        if previous and (previous_group or is_group):
            prior_pair = SessionEngineHub._is_qidian_pair(sess, previous)
            current_pair = SessionEngineHub._is_qidian_pair(sess, message)
            if previous_group and is_group and not (prior_pair or current_pair):
                return
            # 连续群消息也须核实旧模板的来源和双方，不能借上一条群消息跳过私聊保护。
            if not (prior_pair and current_pair and previous['collector_id'] == message['collector_id']):
                raise ValueError('SESSION_IDENTITY_CONFLICT')
        state = sess.get('state') or {}
        im = message.get('im') or {}
        prior_im = previous.get('im') or {}
        bound_self = previous.get('self_id')
        if manual_pair and (bound_self or (sess.get('_manual_display_only') and sess['total_turns'] == 1)):
            if (previous.get('conversation_id') != message['conversation_id']
                    or previous.get('source_account_id') != sess['our_party']
                    or (bound_self and (bound_self != im['self_id'] or previous.get('counterparty_id') != im['peer_id']))):
                raise ValueError('SESSION_IDENTITY_CONFLICT')
            # 引擎继续沿用显示名对应的原账本，原生账号单独钉住，后续手工轮次和持久化重载均保留。
            message.update(self_id=im['self_id'], source_account_id=sess['our_party'],
                           our_trader_name=sess['our_party'], counterparty_name=sess['counterparty'],
                           sender_name=sess['our_party'])
            return
        if bound_self:
            message['self_id'] = bound_self
        for field, explicit in (
            ('source_account_id', payload.get('source_account_id') or payload.get('self_id') or im.get('self_id')),
            ('counterparty_id', message.get('counterparty_id')),
            ('conversation_id', payload.get('conversation_id')),
        ):
            bound = previous.get(field) or state.get(field)
            if bound and str(explicit or '').strip() and str(explicit).strip() != bound:
                raise ValueError('SESSION_IDENTITY_CONFLICT')
            if bound:
                message[field] = bound
        # IM 以稳定账号为准，收发两端可能只在一端带昵称。手填私聊的双方姓名同样须匹配。
        for field, label, direction, im_key in (
            ('our_trader_name', 'our_party', 'sent', 'self_id'),
            ('counterparty_name', 'counterparty', 'received', 'peer_id'),
        ):
            bound = sess[label]
            value = str(payload.get(label) or payload.get(field) or '').strip()
            if value and value != bound:
                if not (im.get(im_key) and str(im[im_key]) == str(prior_im.get(im_key))):
                    raise ValueError('SESSION_IDENTITY_CONFLICT')
            if not value:
                old_name = message[field]
                message[field] = bound
                if message['message_direction'] == direction and message['sender_name'] == old_name:
                    message['sender_name'] = bound
                    if not payload.get('sender_id'):
                        message['sender_id'] = bound

    def _select_money_date_bucket(self, sess: dict, message: dict) -> tuple[str, dict | None, list[dict]]:
        return money_turn_input(message, sess['states_by_date'], sess['histories_by_date'])

    def _prior_turn(self, sess, message, images):
        """同一私聊、同一代次的重投只读原快照。热窗口外按主键回查，禁止二次归约和外发。"""
        mid = message['message_id']
        prior = next((turn for turn in reversed(sess['turns'])
                      if (turn.get('message') or {}).get('message_id') == mid), None)
        if (prior is None and sess['total_turns'] > len(sess['turns'])
                and hasattr(self.db_store, 'load_tester_turn')):
            stored = self.db_store.load_tester_turn(sess['domain'], sess['session_id'], mid)
            if stored and stored[1].get('session_epoch') == sess['session_epoch']:
                prior = stored[1]
        if prior:
            prior_images = (sess.get('_image_inputs') or {}).get(mid)
            if (prior_images is None and (images or prior['message'].get('content_type') in ('mixed', 'image'))
                    and hasattr(self.db_store, 'body_image_metadata')):
                prior_images = self.db_store.body_image_metadata(
                    sess['domain'], sess['session_id'], sess['session_epoch'], mid)
            if (compute_immutable_message_sha256(prior['message'], images=prior_images)
                    != compute_immutable_message_sha256(message, images=images)):
                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
        return prior

    def parse_message(self, payload: dict, *, sync_claim: tuple[str, str] | None = None) -> dict:
        queue_claim = getattr(self._tls, 'queue_claim', None)
        self._tls.queue_claim = None
        req_llm_override = (
            _parse_bool_flag(payload.get('llm_enabled'), True)
            if 'llm_enabled' in payload and payload.get('llm_enabled') is not None
            else None
        )
        if isinstance(payload.get('attachments'), list):
            payload = self._materialize_attachments(payload)
        verified_files = payload.get('verified_files') if isinstance(payload.get('verified_files'), list) else None
        domain, session_id, message = self.normalize_inbound_message(payload)
        # 同步入口也可能与另一服务实例争用同一会话。只对未提交的轮次冲突重试，
        # 重用本次已规范化的消息编号和时间。租约冲突交由队列处理，重置绝不重放。
        for attempt in range(3):
            try:
                return self._parse_turn(payload, domain, session_id, copy.deepcopy(message), queue_claim,
                                        req_llm_override, verified_files, sync_claim)
            except StorageConflictError as exc:
                if queue_claim is not None or str(exc) != 'SESSION_TURN_CHANGED' or attempt == 2:
                    raise

    def _parse_turn(self, payload, domain, session_id, message, queue_claim, req_llm_override, verified_files,
                    sync_claim=None):
        avail_images = self._extract_available_images(payload)
        image_meta = image_meta_from_payload(payload.get('original_images'))
        raw_mq_request = None
        with self._hold_session_ref(
            domain,
            session_id,
            our_party=message['our_trader_name'],
            counterparty=message['counterparty_name'],
        ) as live_session:
            with live_session['lock']:
                cached = (live_session['session_epoch'], live_session['total_turns'])
                head = cached
                if queue_claim is not None:
                    head = queue_claim['session_head']
                elif hasattr(self.db_store, 'session_head'):
                    head = self.db_store.session_head(domain, session_id)
                if head != cached:
                    # 上一轮可能已由其他进程完成，先刷新缓存，避免用旧状态覆盖已提交轮次。
                    loaded = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
                    if loaded is None:
                        with self._registry_lock:
                            if (
                                self._sessions.get((domain, session_id)) is live_session
                                and int(live_session.get('active_refs', 0)) <= 1
                            ):
                                self._sessions.pop((domain, session_id), None)
                        if queue_claim is not None:
                            raise StorageConflictError('QUEUE_SESSION_CHANGED')
                        # P1-13: 同步路径遇远端 purge=True 清库时就地重置过期内存会话并继续本轮
                        live_session['state'] = None
                        live_session['history'] = []
                        live_session['states_by_date'].clear()
                        live_session['histories_by_date'].clear()
                        live_session.pop('money_prices_by_date', None)
                        live_session.pop('_image_inputs', None)
                        live_session.pop('im_last_order', None)
                        live_session['turns'] = []
                        live_session['total_turns'] = 0
                        live_session['session_epoch'] = ''
                        live_session['updated_at'] = utc_now_iso()
                        summary_snap_r = self._make_session_summary(live_session)
                        detail_snap_r = self._make_session_detail(live_session)
                        with self._registry_lock:
                            live_session['_summary_snapshot'] = summary_snap_r
                            live_session['_detail_snapshot'] = detail_snap_r
                            self._sessions[(domain, session_id)] = live_session
                    else:
                        live_session.pop('money_prices_by_date', None)
                        live_session.pop('_image_inputs', None)
                        live_session.pop('im_last_order', None)
                        live_session.update(loaded)
                        detail_snap_l = self._make_session_detail(live_session)
                        with self._registry_lock:
                            live_session['_summary_snapshot'] = self._make_session_summary(live_session)
                            live_session['_detail_snapshot'] = detail_snap_l
                # 浅拷贝会话顶层与多日索引，仅复制本日及显式引用日 / 现券状态；
                # 引擎可能原地修改状态，只有提交成功才让其他请求看见本轮结果。
                sess = {
                    k: v
                    for k, v in live_session.items()
                    if k not in ('lock', 'active_refs', '_summary_snapshot', '_detail_snapshot')
                }
                sess['turns'] = list(live_session['turns'])
                sess['states_by_date'] = OrderedDict(live_session.get('states_by_date') or ())
                sess['histories_by_date'] = OrderedDict(live_session.get('histories_by_date') or ())
                if 'money_prices_by_date' in live_session:
                    sess['money_prices_by_date'] = dict(live_session['money_prices_by_date'])
                manual_event = payload.get('_manual_im_event') if sync_claim is not None else None
                self._bind_private_session(sess, message, payload, manual_pair=bool(manual_event))
                prior = self._prior_turn(sess, message, image_meta)
                if prior:
                    if queue_claim is not None and not self.db_store.finish_queued_qidian_message(queue_claim):
                        raise StorageConflictError('QUEUE_LEASE_LOST')
                    if sync_claim is not None:
                        if self.db_store is not None:
                            self.db_store.finish_sync_message(sync_claim)
                        else:
                            self._remember_sync(sync_claim, domain, session_id, payload.get('time') or 0)
                    return copy.deepcopy(prior)
                ignored_group = message['conversation_type'] == 'group' and self._is_qidian_pair(sess, message)
                self._tls.last_parser_meta = None
                self.tester_jobs.phase('engine')
                with self._metrics_lock:
                    self._active_sessions += 1
                    if self._active_sessions > self._peak_parallel_sessions:
                        self._peak_parallel_sessions = self._active_sessions
                    active_now = self._active_sessions
                t0 = time.perf_counter()
                try:
                    if domain == 'money_market':
                        target_bdate, prev_state, active_history = self._select_money_date_bucket(sess, message)
                    else:
                        target_bdate = ''
                        prev_state = copy.deepcopy(sess['state']) if sess.get('state') is not None else None
                        sess['history'] = list(sess.get('history') or ())
                        active_history = sess['history']

                    if domain == 'money_market' and isinstance(prev_state, dict) and any(
                        prev_state.get(k) and prev_state[k] != message.get(k)
                        for k in ('source_account_id', 'conversation_id')
                    ):
                        raise ValueError('SESSION_IDENTITY_CONFLICT')
                    self.logger.info(
                        '[INGRESS] domain=%s scope=%s dir=%s active_parallel_sessions=%d chars=%d',
                        domain,
                        hashlib.sha256(session_id.encode()).hexdigest()[:16],
                        message['message_direction'],
                        active_now,
                        len(message['raw_text']),
                    )
                    sess_epoch = sess.get('session_epoch') or ''
                    raw_mq_deliveries: list[dict] = []
                    prebuilt_mq_msgs: list[dict] = []
                    b_rows_pre: list[dict] | None = None
                    es_resolved: dict = {}

                    is_replay = (self.replay_scope is not None) or self._replay_mode
                    if domain == 'money_market' and not is_replay:
                        # 资金消息：原始消息与消息引用写入 `huaxia.repo.message`（同一会话同一 message_id 幂等只发一次）。
                        # 此处只在锁内准备报文；同步 Kafka 外发一律在本轮状态提交、释放会话锁后执行，
                        # Dify 失败或轮次冲突重试时不会提前发出。
                        raw_in_for_mq = {**payload, **message}
                        im_sub = payload.get('im') if isinstance(payload.get('im'), dict) else None
                        if im_sub and im_sub.get('message_id'):
                            raw_in_for_mq['message_id'] = str(im_sub['message_id'])
                            rep_mid = str(raw_in_for_mq.get('reply_to_message_id') or '')
                            sess_pref = f'{session_id}:'
                            if rep_mid.startswith(sess_pref):
                                raw_in_for_mq['reply_to_message_id'] = rep_mid[len(sess_pref):]
                        raw_mq_request = (
                            manual_event or (payload.get('_repo_raw_event') if queue_claim is not None else None) or raw_in_for_mq,
                            sess_epoch,
                            int(sess.get('total_turns', 0)) + 1,
                        )

                    memories = sess.setdefault('money_prices_by_date', {})
                    price_memory = memories.get(target_bdate, {})
                    eff_msg = message
                    if ignored_group or message.get('content_type') == 'file':
                        if domain == 'money_market' and prev_state:
                            prev_state = clean_money_state(prev_state)
                        engine_out = _unparsed_message_result(message, prev_state, group=ignored_group)
                        exec_tag = 'group-ignored' if ignored_group else 'attachment-only'
                        b_rows_pre = []
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        self._annotate_im_message(sess, message, engine_out)
                        ui_view = (build_spot_ui_view if domain == 'spot_bond' else build_money_ui_view)(message, engine_out, elapsed_ms)
                    elif domain == 'spot_bond':
                        src = self.workflow_source or self
                        with src._config_lock:
                            eff_llm = src.llm_enabled if req_llm_override is None else (src.llm_enabled and req_llm_override)
                            spot_dify_client = src._dify_clients.get('spot_bond')
                            using_dify = bool(eff_llm and (
                                spot_dify_client is not None
                                or self.spot_engine_driver in ('msg_parser', 'bond_parser')
                                or (self.spot_engine_driver == 'auto' and not self.tester_sandbox
                                    and (os.environ.get('BOND_PARSER_URL') or os.environ.get('BOND_PARSER_DRIVER') or '').strip())
                            ))
                        eff_vision = self._effective_spot_vision(message, avail_images, using_dify)
                        if eff_vision is not None:
                            message['vision'] = eff_vision
                        if eff_vision == 'off':
                            avail_images = None
                        reply_ctx = self._build_reply_context(domain, session_id, sess, message)
                        if reply_ctx is not None:
                            message['reply_context'] = reply_ctx
                        if using_dify and spot_dify_client is not None:
                            effective_state, reference_risk = prev_state, None
                        else:
                            effective_state, reference_risk = prepare_reference(
                                message, prev_state, self.business_es_service, active_history
                            )
                        engine_out, exec_tag = self._run_spot_engine(
                            message,
                            effective_state,
                            active_history,
                            image_paths=avail_images,
                            verified_files=verified_files,
                            llm_enabled_override=req_llm_override,
                        )
                        add_reference_risk(engine_out, reference_risk)
                        self._annotate_im_message(sess, message, engine_out)
                        eff_msg = self._effective_ocr_message(message, engine_out)
                        self.tester_jobs.phase('es')
                        p_meta_spot = getattr(self._tls, 'last_parser_meta', None)
                        is_sec_blocked_spot = engine_out.get('processing_status') == 'security_blocked'
                        already_bond_parser = isinstance(p_meta_spot, dict) and p_meta_spot.get('service') == 'bond_parser'
                        # 旧离线适配器只返回 OCR 文字，无业务行或工作流版本。正式流程产物禁止本地补判。
                        if (not is_sec_blocked_spot and not (p_meta_spot or {}).get('authoritative')
                                and eff_msg.get('raw_text') != message.get('raw_text')):
                            from huaxia.spot_bond_context import _current_text_exercise_flag, _current_text_settlement_raw
                            analysis = engine_out.setdefault('message_analysis', {})
                            analysis.setdefault('stated_exercise_flag', _current_text_exercise_flag(eff_msg.get('raw_text')))
                            analysis.setdefault('stated_settlement_raw', _current_text_settlement_raw(eff_msg.get('raw_text')))
                        if is_sec_blocked_spot or (engine_out.get('message_analysis') or {}).get('ignored_reason'):
                            es_resolved = {
                                'driver': 'security-blocked-skipped' if is_sec_blocked_spot else 'ignored',
                                'es_index': getattr(self.business_es_service, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {},
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                        elif isinstance(p_meta_spot, dict) and isinstance(p_meta_spot.get('es_resolved'), dict):
                            es_resolved = p_meta_spot['es_resolved']
                        elif (
                            isinstance(p_meta_spot, dict)
                            and p_meta_spot.get('authoritative')
                            and not engine_out.get('entity_lookup_requests')
                            and not engine_out.get('quote_results')
                            and not engine_out.get('current_results')
                            and not engine_out.get('deal_results')
                            and not engine_out.get('changes')
                            and not engine_out.get('business_rows')
                            and not (engine_out.get('message_analysis') or {}).get('bond_mentions')
                        ):
                            es_resolved = {
                                'driver': 'authoritative-empty-skipped',
                                'es_index': getattr(self.business_es_service, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {
                                    'our_account': None,
                                    'counterparty_account': None,
                                    'counterparty_institution': None,
                                    'focus_bond': None,
                                },
                                'bond_lookup': {},
                                'risk_flags': [],
                                'es_warnings': [],
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                        else:
                            es_resolved = self.business_es_service.resolve_corpus_entities('spot_bond', eff_msg, engine_out)
                        # 正式工作流的 state 原样进入下一轮，ES 补全只在出站副本中进行。
                        if self.spot_engine_driver == 'auto' and not (p_meta_spot or {}).get('authoritative'):
                            if not is_sec_blocked_spot and not already_bond_parser:
                                engine_out = enrich_spot_result_with_quebee_fields(
                                    engine_out,
                                    message=eff_msg,
                                    fuzzy_service=self.business_es_service,
                                    es_resolved=es_resolved,
                                )
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            if not is_sec_blocked_spot and not is_replay:
                                if isinstance(p_meta_spot, dict) and p_meta_spot.get('mq_messages') is not None:
                                    prebuilt_mq_msgs = list(p_meta_spot['mq_messages'])
                                else:
                                    prebuilt_mq_msgs = build_quebee_mq_messages(
                                        engine_out,
                                        message=eff_msg,
                                        session_id=session_id,
                                        session_epoch=sess_epoch,
                                    )
                                engine_out['quebee_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        else:
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            if not is_sec_blocked_spot and not is_replay:
                                if isinstance(p_meta_spot, dict) and p_meta_spot.get('mq_messages') is not None:
                                    prebuilt_mq_msgs = list(p_meta_spot['mq_messages'])
                                else:
                                    enriched_copy = enrich_spot_result_with_quebee_fields(
                                        engine_out,
                                        message=eff_msg,
                                        fuzzy_service=self.business_es_service,
                                        es_resolved=es_resolved,
                                    )
                                    prebuilt_mq_msgs = build_quebee_mq_messages(
                                        enriched_copy,
                                        message=eff_msg,
                                        session_id=session_id,
                                        session_epoch=sess_epoch,
                                    )
                        if not is_sec_blocked_spot and not is_replay and (p_meta_spot or {}).get('authoritative'):
                            engine_out['quebee_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        if reference_risk or engine_out.get('quebee_fields_canonical'):
                            for flag in engine_out.get('issues') or []:
                                if flag.get('source') == 'bond_identity' and flag not in es_resolved.setdefault('risk_flags', []):
                                    es_resolved['risk_flags'].append(flag)
                        ui_view = build_spot_ui_view(message, engine_out, elapsed_ms, es_entities=es_resolved)
                    else:
                        engine_state = (repo_parser_state(prev_state, sess['states_by_date'])
                                        if self._uses_repo_parser() else prev_state)
                        engine_out, exec_tag = self._run_money_engine(
                            message,
                            engine_state,
                            active_history,
                            image_paths=avail_images,
                            verified_files=verified_files,
                            llm_enabled_override=req_llm_override,
                        )
                        if engine_out.get('processing_status') != 'security_blocked':
                            target_bdate = money_write_day(message, prev_state, engine_out.get('state'))
                        # 以工作流选定的原日读取核销、行情和出站编号，不借用今日的同名账本。
                        prev_state = sess['states_by_date'].get(target_bdate) or {}
                        prev_deals_snap = copy.deepcopy(prev_state.get('deals') or [])
                        prev_deal_seq_snap = int(prev_state.get('deal_seq') or 0)
                        prev_mq_ledger_snap = copy.deepcopy(prev_state.get('_repo_mq_ledger') or {})
                        if prev_mq_ledger_snap and isinstance(engine_out.get('state'), dict):
                            engine_out['state'].setdefault('_repo_mq_ledger', prev_mq_ledger_snap)
                        self._annotate_im_message(sess, message, engine_out)
                        eff_msg = self._effective_ocr_message(message, engine_out)
                        self.tester_jobs.phase('es')
                        p_meta_repo = getattr(self._tls, 'last_parser_meta', None)
                        is_sec_blocked_repo = engine_out.get('processing_status') == 'security_blocked'
                        if is_sec_blocked_repo or (engine_out.get('message_analysis') or {}).get('ignored_reason'):
                            es_resolved = {
                                'driver': 'security-blocked-skipped' if is_sec_blocked_repo else 'ignored',
                                'es_index': getattr(self.business_es_service, 'es_index', ''),
                                'count': 0,
                                'counts_by_type': {},
                                'slots': {},
                                'items': [],
                                'elapsed_ms': 0.0,
                            }
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                        elif (
                            isinstance(p_meta_repo, dict)
                            and p_meta_repo.get('mq_messages') is not None
                            and isinstance(p_meta_repo.get('es_resolved'), dict)
                        ):
                            es_resolved = p_meta_repo['es_resolved']
                            engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                            prebuilt_mq_msgs = list(p_meta_repo['mq_messages'])
                            if p_meta_repo.get('business_rows') is not None:
                                b_rows_pre = list(p_meta_repo['business_rows'])
                        else:
                            remote = bool((p_meta_repo or {}).get('authoritative'))
                            has_post_ocr = bool(
                                eff_msg is not message
                                and eff_msg.get('ocr_text_normalized')
                                and eff_msg.get('raw_text') != message.get('raw_text')
                            )
                            if remote:
                                es_resolved = engine_out.get('es_entity_recognitions') or {}
                                # 与内网运行时一致：待澄清/阻断的消息不再后置查 ES，也不重写复核标签。
                                if (has_post_ocr and self.business_es_service is not None
                                        and not money_effect_blocked(engine_out)):
                                    previous_flags = list(engine_out.get('review_flags') or [])
                                    if hasattr(self.business_es_service, 'fuzzy_match') or hasattr(self.business_es_service, 'fuzzy_match_cached'):
                                        engine_out, ocr_es = enrich_authoritative_ocr_result(
                                            engine_out,
                                            message=eff_msg,
                                            fuzzy_service=self.business_es_service,
                                            previous_collaterals=(prev_state or {}).get('collateral_records'),
                                            prev_deals=prev_deals_snap,
                                            prev_deal_seq=prev_deal_seq_snap,
                                            deal_condition_rule=self._money_deal_rule(eff_msg),
                                        )
                                        es_resolved = ocr_es
                                    else:
                                        ocr_es = self.business_es_service.resolve_corpus_entities('money_market', eff_msg, engine_out)
                                        if isinstance(ocr_es, dict):
                                            merged_slots = dict(ocr_es.get('slots') or {})
                                            for sk, sv in (es_resolved.get('slots') or {}).items():
                                                if sv:
                                                    merged_slots[sk] = sv
                                            merged_lookup = dict(ocr_es.get('bond_lookup') or {})
                                            for bk, bv in (es_resolved.get('bond_lookup') or {}).items():
                                                if bv:
                                                    merged_lookup[bk] = bv
                                            merged_items = list(es_resolved.get('items') or [])
                                            seen_eids = {
                                                (it.get('entity_type'), it.get('entity_id') or it.get('code'))
                                                for it in merged_items if isinstance(it, dict)
                                            }
                                            for it in ocr_es.get('items') or []:
                                                if isinstance(it, dict):
                                                    ek = (it.get('entity_type'), it.get('entity_id') or it.get('code'))
                                                    if ek not in seen_eids:
                                                        seen_eids.add(ek)
                                                        merged_items.append(it)
                                            merged_risks = list(es_resolved.get('risk_flags') or [])
                                            for rf in ocr_es.get('risk_flags') or []:
                                                if rf not in merged_risks:
                                                    merged_risks.append(rf)
                                            es_resolved = {
                                                **ocr_es,
                                                **es_resolved,
                                                'slots': merged_slots,
                                                'bond_lookup': merged_lookup,
                                                'items': merged_items,
                                                'risk_flags': merged_risks,
                                            }
                                            reconcile_ocr_review_flags(engine_out, es_resolved, {})
                                    engine_out['es_entity_recognitions'] = {k: v for k, v in es_resolved.items() if k != 'bond_lookup'}
                                    complete_ocr_rows(engine_out, es_resolved, previous_flags=previous_flags)
                                    if isinstance(p_meta_repo, dict):
                                        post_flags = list(engine_out.get('review_flags') or [])
                                        p_meta_repo['review_flags'] = post_flags
                                        p_meta_repo['review_status'] = 'flagged' if post_flags else ''
                                        if isinstance(engine_out.get('business_rows'), list):
                                            p_meta_repo['business_rows'] = engine_out['business_rows']
                            else:
                                engine_out, es_resolved = enrich_repo_result_with_fuzzy_entities(
                                    engine_out,
                                    message=eff_msg,
                                    fuzzy_service=self.business_es_service,
                                    previous_collaterals=(prev_state or {}).get('collateral_records'),
                                    prev_deals=prev_deals_snap,
                                    prev_deal_seq=prev_deal_seq_snap,
                                    deal_condition_rule=self._money_deal_rule(eff_msg),
                                )
                            if prev_mq_ledger_snap and isinstance(engine_out.get('state'), dict) and '_repo_mq_ledger' not in engine_out['state']:
                                engine_out['state']['_repo_mq_ledger'] = prev_mq_ledger_snap
                            p_trace_tmp = p_meta_repo.get('parser_trace') if isinstance(p_meta_repo, dict) else None
                            p_flags_tmp = p_meta_repo.get('review_flags') if isinstance(p_meta_repo, dict) else None
                            fast_tmp = bool(p_meta_repo.get('fast_path', True)) if isinstance(p_meta_repo, dict) else (not str(exec_tag).startswith('dify-http:'))
                            if isinstance(engine_out.get('business_rows'), list):
                                b_rows_pre = list(engine_out['business_rows'])
                            else:
                                try:
                                    b_rows_pre = build_repo_business_rows(
                                        engine_out,
                                        message=eff_msg,
                                        parser_trace=p_trace_tmp or {'fast_path': fast_tmp},
                                        review_flags=p_flags_tmp,
                                        es_resolved=es_resolved,
                                    )
                                except TypeError:
                                    b_rows_pre = build_repo_business_rows(
                                        engine_out,
                                        message=eff_msg,
                                        parser_trace=p_trace_tmp or {'fast_path': fast_tmp},
                                        review_flags=p_flags_tmp,
                                    )
                            if not is_replay:
                                prebuilt_mq_msgs = build_repo_mq_messages(
                                    engine_out,
                                    message=eff_msg,
                                    session_id=session_id,
                                    session_epoch=sess_epoch,
                                    es_resolved=es_resolved,
                                    fuzzy_service=(self.business_es_service if (not remote or has_post_ocr) else None),
                                    workflow_authoritative=remote,
                                    business_rows=b_rows_pre,
                                    deal_condition_rule=self._money_deal_rule(eff_msg),
                                )
                                engine_out['repo_mq_messages'] = [copy.deepcopy(m['payload']) for m in prebuilt_mq_msgs]
                        elapsed_ms = (time.perf_counter() - t0) * 1000.0
                        original_text = payload.get('raw_text')
                        if original_text is None:
                            original_text = payload.get('content')
                        if not isinstance(original_text, str) or original_text.strip() != message.get('raw_text'):
                            original_text = None
                        price_memory = (copy.deepcopy(memories[target_bdate]) if target_bdate in memories
                                        else _restore_money_prices(prev_state or {}, sess['turns']))
                        ui_view = build_money_ui_view(
                            message, engine_out, elapsed_ms, es_entities=es_resolved,
                            sequence=int(sess.get('total_turns', 0)) + 1, business_rows=b_rows_pre,
                            price_memory=price_memory, original_text=original_text,
                        )

                    self.tester_jobs.phase('business')
                    is_security_blocked = engine_out.get('processing_status') == 'security_blocked'
                    if (not is_security_blocked and not ignored_group
                            and not (domain == 'money_market' and rejected_reference(engine_out))):
                        new_state = engine_out.get('state')
                        hist_item = history_message(message)
                        if domain == 'money_market':
                            states_by_date = sess['states_by_date']
                            histories_by_date = sess['histories_by_date']
                            if new_state is not None:
                                memories[target_bdate] = price_memory
                                states_by_date[target_bdate] = new_state
                                states_by_date.move_to_end(target_bdate)
                            b_hist = list(histories_by_date.get(target_bdate, ()))
                            b_hist.append(hist_item)
                            histories_by_date[target_bdate] = b_hist[-32:]
                            histories_by_date.move_to_end(target_bdate)
                            while len(states_by_date) > 7:
                                old_d, _ = states_by_date.popitem(last=False)
                                histories_by_date.pop(old_d, None)
                                memories.pop(old_d, None)
                            while len(histories_by_date) > 7:
                                histories_by_date.popitem(last=False)
                            # 历史修订只改原日，主视图和后续未引用消息仍从发生日继续。
                            current_day = _scope_date(message)
                            sess['state'] = states_by_date.get(current_day)
                            sess['history'] = list(histories_by_date.get(current_day, ()))
                        else:
                            sess['state'] = new_state
                            sess['history'].append(hist_item)
                            if len(sess['history']) > 32:
                                sess['history'] = sess['history'][-32:]

                    sess['updated_at'] = utc_now_iso()
                    sess['total_turns'] = int(sess.get('total_turns', 0)) + 1
                    turn_no = sess['total_turns']
                    ui_view['turn_no'] = turn_no
                    ui_view['execution_engine'] = exec_tag
                    public_engine = {k: v for k, v in engine_out.items() if k != 'state'}
                    sess_epoch = sess.get('session_epoch') or ''
                    p_meta = getattr(self._tls, 'last_parser_meta', None)
                    self._tls.last_parser_meta = None

                    p_trace = p_meta.get('parser_trace') if isinstance(p_meta, dict) else None
                    p_flags = p_meta.get('review_flags') if isinstance(p_meta, dict) else None
                    if es_resolved.get('risk_flags'):
                        p_flags = list(p_flags or [])
                        p_flags.extend(f for f in es_resolved['risk_flags'] if f not in p_flags)
                    p_rev_status = str(p_meta.get('review_status') or '') if isinstance(p_meta, dict) else ''
                    if isinstance(p_meta, dict):
                        fast_flag = bool(p_meta.get('fast_path', True))
                    else:
                        fast_flag = not str(exec_tag).startswith('dify-http:')

                    route_dec_obj = message.get('route_decision') if isinstance(message.get('route_decision'), dict) else {
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'domain': domain,
                        'matched_layer': 'L7_DEFAULT',
                        'reason': f'分发至 {DOMAIN_TO_PARSER[domain]}',
                        'collector_id': str(message.get('collector_id') or 'direct'),
                        'confidence': 1.0,
                        'signals': [],
                    }
                    if isinstance(p_trace, dict) and 'route_decision' not in p_trace:
                        p_trace = {**p_trace, 'route_decision': route_dec_obj}

                    if b_rows_pre is not None:
                        b_rows = b_rows_pre
                    elif isinstance(p_meta, dict) and p_meta.get('business_rows') is not None:
                        b_rows = list(p_meta['business_rows'])
                    elif domain == 'spot_bond':
                        try:
                            b_rows = build_bond_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                fuzzy_service=self.business_es_service,
                                es_resolved=es_resolved,
                            )
                        except TypeError:
                            b_rows = build_bond_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                fuzzy_service=self.business_es_service,
                            )
                    else:
                        try:
                            b_rows = build_repo_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                                es_resolved=es_resolved,
                            )
                        except TypeError:
                            b_rows = build_repo_business_rows(
                                engine_out,
                                message=eff_msg,
                                parser_trace=p_trace or {'fast_path': fast_flag},
                                review_flags=p_flags,
                            )

                    route_payloads = (
                        []
                        if is_replay or ignored_group
                        else self.pusher.build_route_payloads(
                            domain,
                            session_id,
                            message,
                            engine_out,
                            ui_view,
                            session_epoch=sess_epoch or None,
                        )
                    )

                    transactional_mq = self.db_store is not None and isinstance(self.mq_publisher, MqQueuePublisher)
                    self.tester_jobs.phase('mq')
                    mq_rec = None
                    if not is_replay and self.mq_publisher is not None and not is_security_blocked and not ignored_group:
                        mq_rec = self.mq_publisher.stage_parsed_turn(
                            domain=domain,
                            session_id=session_id,
                            session_epoch=sess_epoch,
                            turn_no=turn_no,
                            message=message,
                            engine_result=engine_out,
                            business_rows=b_rows,
                            fast_path=fast_flag,
                            risk_flags=list(p_flags or []),
                            execution_engine=exec_tag,
                            collector_id=str(route_dec_obj.get('collector_id') or message.get('collector_id') or ''),
                            route_decision=route_dec_obj,
                            **({'draft_only': True} if transactional_mq else {}),
                        )
                    mq_args = dict(domain=domain, session_id=session_id, session_epoch=sess_epoch,
                                   turn_no=turn_no, mq_messages=prebuilt_mq_msgs)
                    mq_drafts = []
                    raw_drafts = []
                    inserted_mq = set()
                    if transactional_mq:
                        mq_drafts = self.mq_publisher.enqueue_prebuilt_messages(**mq_args, draft_only=True)
                        if raw_mq_request is not None and (sync_claim is None or manual_event):
                            # 直接解析在本轮事务中一并落原始消息。同步采集已先行登记，
                            # 异步队列恢复时则用原采集报文补齐缺失的草稿。
                            raw_input, raw_epoch, raw_seq = raw_mq_request
                            raw_item = build_repo_raw_message_mq_item(
                                raw_input, session_id=session_id, session_epoch=raw_epoch,
                                message_seq_default=raw_seq,
                            )
                            if raw_item is not None:
                                raw_drafts = self.mq_publisher.enqueue_prebuilt_messages(
                                    domain=domain, session_id=session_id, session_epoch=raw_epoch,
                                    turn_no=raw_seq, mq_messages=[raw_item], draft_only=True,
                                )
                    if self.db_store is not None:
                        try:
                            occ_ms = int((message.get('im') or {}).get('time_ms') or _instant(message).timestamp() * 1000)
                        except Exception:
                            occ_ms = epoch_ms_now()
                        outbox_drafts = [
                            {
                                'delivery_id': p_obj['delivery_id'],
                                'route': r_name,
                                'route_cn': p_obj.get('route_cn', r_name),
                                'target_url': self.pusher._resolve_route_url(r_name) or '',
                                'payload': p_obj,
                                'status': 'pending' if self.pusher._resolve_route_url(r_name) else 'recorded_dry_run',
                                'attempts': 0,
                                'max_attempts': self.pusher.max_attempts,
                                'pushed_at': p_obj.get('pushed_at') or sess['updated_at'],
                            }
                            for r_name, p_obj in route_payloads
                        ]
                        self.tester_jobs.phase('database')
                        inserted_mq = self.db_store.record_turn_and_outbox(
                            queue_claim=queue_claim,
                            sync_claim=sync_claim,
                            check_head=True,
                            mq_drafts=[*raw_drafts, *mq_drafts, *([mq_rec] if transactional_mq and mq_rec else [])],
                            domain=domain,
                            session_id=session_id,
                            our_party=sess['our_party'],
                            counterparty=sess['counterparty'],
                            session_epoch=sess_epoch,
                            total_turns=turn_no,
                            state=sess['state'],
                            history=sess['history'],
                            states_by_date=sess['states_by_date'],
                            histories_by_date=sess['histories_by_date'],
                            created_at=sess['created_at'],
                            updated_at=sess['updated_at'],
                            turn_no=turn_no,
                            execution_engine=exec_tag,
                            message=self.tester_jobs.for_storage(message),
                            ui_view=ui_view,
                            # 保存本轮实际展示的业务快照，避免重启后以另一版代码重算或丢失复核标签。
                            engine_result={**public_engine, 'business_rows': b_rows},
                            occurred_at_ms=occ_ms,
                            outbox_drafts=outbox_drafts,
                            images=image_meta,
                            parser_trace=p_trace,
                            review_flags=p_flags,
                            review_status=p_rev_status,
                        )

                    parser_digest = {
                        'service': 'bond_parser' if domain == 'spot_bond' else 'repo_parser',
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'driver': str((p_trace or {}).get('driver') or exec_tag.split(':', 1)[0]),
                        'fast_path': fast_flag,
                        'fast_path_label': '纯规则直出' if fast_flag else '大模型辅助',
                        'risk_flags': list(p_flags or []),
                        'review_status': p_rev_status,
                        'route_decision': route_dec_obj,
                    }

                    turn_record = {
                        'turn_no': turn_no,
                        'domain': domain,
                        'target_parser': DOMAIN_TO_PARSER[domain],
                        'route_decision': route_dec_obj,
                        'session_id': session_id,
                        'session_epoch': sess_epoch,
                        'execution_engine': exec_tag,
                        'workflow_id': (p_trace or {}).get('workflow_id') or '',
                        'workflow_run_id': (p_trace or {}).get('workflow_run_id') or '',
                        'workflow_attempts': (p_trace or {}).get('workflow_attempts') or [],
                        'used_llm': not fast_flag,
                        'message': message,
                        'ui_view': ui_view,
                        'business_rows': b_rows,
                        'downstream_deliveries': [],
                        'mq_deliveries': list(raw_mq_deliveries),
                        'engine_result': public_engine,
                        'parser': parser_digest,
                        'risk_flags': list(p_flags or []),
                        'mq_event_id': mq_rec['event_id'] if mq_rec else '',
                    }
                    sess['turns'].append(turn_record)
                    if image_meta:
                        sess.setdefault('_image_inputs', {})[message['message_id']] = image_meta
                    if len(sess['turns']) > self._max_turns_per_session:
                        for old in sess['turns'][:-self._max_turns_per_session]:
                            sess.get('_image_inputs', {}).pop(old['message']['message_id'], None)
                        del sess['turns'][:-self._max_turns_per_session]
                    live_session.update(sess)
                    summary_snap = self._make_session_summary(live_session)
                    detail_snap = self._make_session_detail(live_session)
                    with self._registry_lock:
                        live_session['_summary_snapshot'] = summary_snap
                        live_session['_detail_snapshot'] = detail_snap
                    if sync_claim and self.db_store is None:
                        self._remember_sync(sync_claim, domain, session_id, payload.get('time') or 0)
                finally:
                    with self._metrics_lock:
                        self._active_sessions -= 1
                        self._total_parsed += 1

        # PERF-P0-3: 状态提交后立即释放 live_session['lock']，下游 HTTP 推送、MQ 外发与磁盘日志在锁外完成。
        if is_replay:
            return turn_record

        def _emit_raw_after_commit():
            # 本轮已提交，原始消息外发异常只留痕，由 Outbox 补投，不影响已落库的解析结果。
            if raw_mq_request is None:
                return list(raw_mq_deliveries)
            try:
                return self.emit_repo_raw_message_once(
                    raw_mq_request[0],
                    session_id=session_id,
                    session_epoch=raw_mq_request[1],
                    seq_hint=raw_mq_request[2],
                )
            except Exception:
                self.logger.exception('[MQ] raw message emit failed after commit session=%s',
                                      hashlib.sha256(session_id.encode()).hexdigest()[:16])
                return []

        if not transactional_mq:
            # 无事务 Outbox：原始消息先于业务 MQ 外发。
            raw_mq_deliveries = _emit_raw_after_commit()
            turn_record['mq_deliveries'] = list(raw_mq_deliveries)
        self.tester_jobs.phase('delivery')
        deliveries = self.pusher.push_for_message(
            domain,
            session_id,
            message,
            engine_out,
            ui_view,
            session_epoch=sess_epoch or None,
            turn_no=turn_no,
            route_payloads=route_payloads,
            persisted=self.db_store is not None,
        )
        turn_record['downstream_deliveries'] = list(deliveries)
        self.tester_jobs.phase('mq')
        if transactional_mq:
            if raw_drafts:
                raw_mq_deliveries = self.mq_publisher.publish_committed_messages(
                    [r for r in raw_drafts if r['mq_message_id'] in inserted_mq], inserted_mq,
                )
            business_mq = self.mq_publisher.publish_committed_messages(mq_drafts, inserted_mq)
        else:
            business_mq = self.mq_publisher.enqueue_prebuilt_messages(**mq_args)
        turn_record['mq_deliveries'] = [*raw_mq_deliveries, *business_mq]

        if self.journal_path is not None:
            with self._journal_lock:
                self.journal_path.parent.mkdir(parents=True, exist_ok=True)
                with self.journal_path.open('a', encoding='utf-8') as jf:
                    jf.write(json.dumps({
                        'ts': utc_now_iso(),
                        'domain': domain,
                        'session_id': session_id,
                        'turn_no': turn_no,
                        'execution_engine': exec_tag,
                        'message': message,
                        'ui_view': ui_view,
                        'deliveries': [{'route': d['route'], 'status': d['status'], 'delivery_id': d['delivery_id']} for d in deliveries],
                    }, ensure_ascii=False) + '\n')

        self.logger.info(
            '[PARSE] domain=%s engine=%s session=%s turn=%d message_id=%s intent=%r inquiry_id=%s deliveries=%d elapsed_ms=%.2f',
            domain,
            exec_tag,
            session_id,
            turn_no,
            message['message_id'],
            ui_view['intent_cn'],
            ui_view['inquiry_id'] or '-',
            len(deliveries),
            elapsed_ms,
        )
        return turn_record

    def _verify_attachments_list(self, attachments: list[dict]) -> tuple[list[dict], list[dict]]:
        """逐个严格校验附件完整性（sha256、字节大小、磁盘实体非空），返回 (verified_records, failed_files)。"""
        verified_records: list[dict] = []
        failed_files: list[dict] = []
        for idx, att in enumerate(attachments):
            if not isinstance(att, dict):
                continue
            fid = str(att.get('file_id') or '')
            if self.media_store is None:
                failed_files.append({
                    'index': idx,
                    'type': str(att.get('type') or 'file'),
                    'file_id': fid,
                    'name': str(att.get('name') or ''),
                    'reason': 'MEDIA_STORE_UNAVAILABLE',
                    'corrupted_purged': False,
                })
                continue
            ver = self.media_store.verify(fid)
            if not ver.get('ok'):
                failed_files.append({
                    'index': idx,
                    'type': str(att.get('type') or 'file'),
                    'file_id': fid,
                    'name': str(att.get('name') or ''),
                    'reason': str(ver.get('reason') or 'FILE_VERIFY_FAILED'),
                    'corrupted_purged': bool(ver.get('corrupted_purged', False)),
                    'purge_failed': bool(ver.get('purge_failed', False)),
                })
            else:
                verified_records.append(ver)
        return verified_records, failed_files

    def _materialize_attachments(self, payload: dict) -> dict:
        """消费时按 file_id 严格校验并加载附件，确保文件与消息同时完整送达 msg_parser。

        - 默认开启 IM_ATOMIC_FILE_CHECK=1：任何附件缺失或 sha256/大小校验失败即触发原子退回，
          清理损坏文件并抛 ImAttachmentRollbackError，msg_parser 绝不执行；
        - 校验通过时：图片同步注入 original_images，所有附件完整字节+元数据同步注入 verified_files。
        """
        out = dict(payload)
        atts: list[dict] = []
        images: list[dict] = []
        verified_files: list[dict] = []
        failed_files: list[dict] = []
        raw_atts = [a for a in (payload.get('attachments') or []) if isinstance(a, dict)]
        for idx, att in enumerate(raw_atts):
            item = dict(att)
            fid = item.get('file_id')
            ver = self.media_store.verify(fid) if self.media_store is not None else {'ok': False, 'reason': 'MEDIA_STORE_UNAVAILABLE'}
            if ver.get('ok'):
                meta = ver['meta']
                raw = ver['bytes']
                item['status'] = 'available'
                item['verified'] = True
                item['sha256'] = ver['sha256']
                item['mime'] = meta.get('mime') or item.get('mime') or ''
                item['size'] = ver['size']
                item['name'] = item.get('name') or meta.get('name') or ''
                verified_files.append({
                    'file_id': ver['file_id'],
                    'sha256': ver['sha256'],
                    'type': item.get('type') or meta.get('type') or 'file',
                    'name': item['name'],
                    'mime': item['mime'],
                    'size_bytes': ver['size'],
                    'storage_path': meta.get('storage_path') or '',
                    'bytes': raw,
                })
                if item.get('type') == 'image':
                    images.append({
                        'status': 'available',
                        'data_base64': base64.b64encode(raw).decode('ascii'),
                        'sha256': ver['sha256'],
                        'size_bytes': ver['size'],
                        'media_type': item['mime'],
                    })
            else:
                failed_files.append({
                    'index': idx,
                    'type': str(item.get('type') or 'file'),
                    'file_id': str(fid or ''),
                    'name': str(item.get('name') or ''),
                    'reason': str(ver.get('reason') or 'FILE_NOT_UPLOADED'),
                    'corrupted_purged': bool(ver.get('corrupted_purged', False)),
                    'purge_failed': bool(ver.get('purge_failed', False)),
                })
                item['status'] = 'missing'
                item['verified'] = False
                if item.get('type') == 'image':
                    images.append({'status': 'missing_original', 'reason': str(ver.get('reason') or 'file_not_uploaded').lower()})
            atts.append(item)
        if failed_files and self.im_atomic_file_check:
            im_meta = payload.get('im') if isinstance(payload.get('im'), dict) else {}
            raise ImAttachmentRollbackError(
                failed_files,
                message_id=str(im_meta.get('message_id') or payload.get('message_id') or ''),
                session_id=str(payload.get('session_id') or payload.get('conversation_id') or ''),
                domain=str(payload.get('domain') or ''),
                time_ms=int(im_meta.get('time_ms') or 0),
                message_seq=int(im_meta.get('message_seq') or payload.get('source_sequence') or 0),
            )
        out['attachments'] = atts
        if images:
            out['original_images'] = images
        if verified_files:
            out['verified_files'] = verified_files
        return out

    def _annotate_im_message(self, sess: dict, message: dict, engine_out: dict) -> None:
        """外部 IM 消息：迟到标记（MESSAGE_OUT_OF_ORDER）与不支持附件的 notice（ATTACHMENT_NOT_PARSED）。"""
        im = message.get('im') if isinstance(message.get('im'), dict) else None
        if im is None:
            return
        mid = str(message.get('message_id') or '')
        key = (int(im.get('time_ms') or 0), int(im.get('message_seq') or 0))
        last = sess.get('im_last_order')
        if last is not None and tuple(last) > key:
            engine_out.setdefault('issues', []).append({
                'code': 'MESSAGE_OUT_OF_ORDER',
                'message_id': mid,
                'detail': {'time_ms': key[0], 'message_seq': key[1], 'last_time_ms': last[0], 'last_message_seq': last[1]},
            })
        else:
            sess['im_last_order'] = key
        unparsed = [a for a in (message.get('attachments') or []) if a.get('type') != 'image']
        if unparsed:
            ma = engine_out.setdefault('message_analysis', {})
            notices = ma.setdefault('notices', [])
            notices.append({
                'message_id': mid,
                'code': 'ATTACHMENT_NOT_PARSED',
                'types': sorted({str(a.get('type')) for a in unparsed}),
                'file_ids': [a.get('file_id') for a in unparsed],
            })

    def _effective_spot_vision(self, message: dict, avail_images: list[dict] | None, using_dify: bool) -> str | None:
        """现券视觉开关。请求 vision 优先，其次 SPOT_VISION。非图片消息返回 None（不写入消息）。

        - off：不上传原图、不进 OCR；
        - on/auto + Dify：上传可用原图进 OCR；
        - 本地 DSL 没有视觉模型：有原图字节但没有现成转录时按 off 处理（记 IMAGE_SKIPPED，不报错）。
        """
        is_image = message.get('content_type') in ('image', 'mixed') or bool(
            re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I)
        )
        requested = str(message.get('vision') or '').strip().lower() or spot_vision_setting()
        if requested not in ('on', 'off', 'auto'):
            requested = 'auto'
        if not is_image and 'vision' not in message:
            return None
        if requested == 'off':
            return 'off'
        if not using_dify and avail_images and not str(message.get('ocr_output') or '').strip():
            return 'off'
        return requested

    def _build_reply_context(self, domain: str, session_id: str, sess: dict, message: dict) -> dict | None:
        """被引消息在本会话已识别出的行情/询价/成交（内存轮次优先，其次数据库），压缩后随 message_json 送入 Dify。"""
        rr = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
        snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else {}
        ref = str(message.get('reply_to_message_id') or rr.get('message_id') or snap.get('message_id') or '').strip()
        if not ref or ref == message.get('message_id'):
            return None
        record = None
        for turn in reversed(sess.get('turns') or []):
            if str((turn.get('message') or {}).get('message_id') or '') == ref:
                record = {
                    'source': 'session',
                    'raw_text': (turn.get('message') or {}).get('raw_text') or '',
                    'message_direction': (turn.get('message') or {}).get('message_direction'),
                    'engine_result': turn.get('engine_result') or {},
                }
                break
        if record is None and self.db_store is not None:
            try:
                loaded = self.db_store.load_message_record(domain, session_id, sess.get('session_epoch') or '', ref)
            except Exception:
                loaded = None
            if loaded is not None:
                record = {'source': 'database', **loaded}
        if record is None:
            return None
        eng = record.get('engine_result') if isinstance(record.get('engine_result'), dict) else {}
        analysis = eng.get('message_analysis') if isinstance(eng.get('message_analysis'), dict) else {}
        target_ids = set(analysis.get('target_inquiry_ids') or [])
        all_inqs = {
            x.get('inquiry_id'): x for x in [*(eng.get('current_results') or []), *(eng.get('final_results') or [])]
            if isinstance(x, dict) and x.get('inquiry_id')
        }

        def _slim_fields(item: dict, keys: tuple[str, ...]) -> dict:
            f = item.get('fields') if isinstance(item.get('fields'), dict) else {}
            return {k: f.get(k) for k in keys if f.get(k) is not None}

        quotes = [
            {'quote_id': q.get('quote_id'), **_slim_fields(q, ('bond_code', 'bond_name', 'quote_side', 'bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan'))}
            for q in (eng.get('quote_results') or []) if isinstance(q, dict)
        ][:20]
        inquiries = [
            {'inquiry_id': iid, 'status': all_inqs[iid].get('status'), **_slim_fields(all_inqs[iid], ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'))}
            for iid in target_ids if iid in all_inqs
        ][:20]
        deals = [
            {'deal_id': d.get('deal_id'), 'inquiry_id': d.get('inquiry_id'), 'status': d.get('status'), **_slim_fields(d, ('bond_code', 'bond_name', 'yield_pct', 'volume_wan', 'our_direction'))}
            for d in (eng.get('deal_results') or []) if isinstance(d, dict)
        ][:10]
        return {
            'message_id': ref,
            'source': record['source'],
            'message_direction': record.get('message_direction'),
            'raw_text': str(record.get('raw_text') or '')[:2000],
            'quotes': quotes,
            'inquiries': inquiries,
            'deals': deals,
        }

    def parse_batch(self, messages: list[dict], *, default_domain: str = 'spot_bond', default_session_id: str | None = None, reset_before: bool = False) -> dict:
        """批量顺序/多会话导入解析：复用长生命周期全局会话调度器，跨会话并发、同会话严格 FIFO 串行！"""
        if not isinstance(messages, list) or not messages:
            raise ValueError('BATCH_MESSAGES_EMPTY')
        prepared = []
        touched_sessions = set()
        imported_ids = {}
        for idx, item in enumerate(messages, 1):
            if not isinstance(item, dict):
                raise ValueError(f'INVALID_MESSAGE_AT_{idx}')
            merged = dict(item)
            merged.setdefault('domain', default_domain)
            if default_session_id and not merged.get('session_id') and not merged.get('conversation_id'):
                merged['session_id'] = default_session_id
            dom, sid, norm_msg = self.normalize_inbound_message(merged)
            merged['domain'] = dom
            merged['session_id'] = sid
            if isinstance(norm_msg, dict):
                if norm_msg.get('source_account_id') is not None:
                    merged['source_account_id'] = norm_msg['source_account_id']
                if norm_msg.get('conversation_id') is not None:
                    merged['conversation_id'] = norm_msg['conversation_id']
            if merged.get('legacy_batch_import'):
                seq = merged.get('source_sequence')
                if type(seq) is not int or (dom, sid, seq) in imported_ids:
                    raise ValueError('BATCH_SEQUENCE_INVALID')
                ref = merged.pop('reply_source_sequence', None)
                if ref is not None:
                    if type(ref) is not int or (dom, sid, ref) not in imported_ids:
                        raise ValueError('BATCH_REPLY_INVALID')
                    merged['reply_to_message_id'] = imported_ids[dom, sid, ref]
                merged['message_id'] = 'import-' + uuid.uuid4().hex
                imported_ids[dom, sid, seq] = merged['message_id']
            touched_sessions.add((dom, sid))
            prepared.append(merged)

        if reset_before:
            for dom, sid in touched_sessions:
                self.reset_session(dom, sid)

        t0 = time.perf_counter()
        outputs = self._dispatcher.run_batch(
            prepared,
            session_key_fn=lambda m: f"{m['domain']}::{m['session_id']}",
        )
        audit = self._dispatcher.stats()
        elapsed_s = round(time.perf_counter() - t0, 3)
        results = [o['result'] for o in outputs]
        return {
            'total_messages': len(results),
            'total_sessions': len(touched_sessions),
            'elapsed_seconds': elapsed_s,
            'concurrency_audit': {
                'max_workers': audit['max_workers'],
                'peak_parallel_sessions': audit['peak_parallel_sessions'],
                'max_intra_session_concurrency': audit['max_intra_session_concurrency'],
                'intra_session_violations': audit['intra_session_violations'],
            },
            'results': results,
        }

    def list_sessions(self, *, domain: str | None = None, limit: int | None = None, offset: int = 0) -> list[dict]:
        eff_limit = self._max_sessions if limit is None else max(1, min(int(limit), 1000))
        if self.db_store is not None:
            return self.db_store.list_sessions(domain=domain, limit=eff_limit, offset=offset)
        with self._registry_lock:
            snaps = [
                s.get('_summary_snapshot') or self._make_session_summary(s)
                for s in self._sessions.values()
                if not domain or s['domain'] == domain
            ]
        out = [dict(sn) for sn in snaps]
        out.sort(key=lambda x: x['updated_at'], reverse=True)
        off = max(0, int(offset))
        return out[off : off + eff_limit]

    def get_session_detail(self, domain: str, session_id: str) -> dict | None:
        with self._hold_existing_session_ref(domain, session_id) as sess:
            if sess is not None:
                # P1-13: 非阻塞获取会话锁；若会话正在执行长耗时 Dify 调用，直接返回最新已提交快照（或回查 DB）不阻塞读接口
                if sess['lock'].acquire(blocking=False):
                    try:
                        return self._make_session_detail(sess)
                    finally:
                        sess['lock'].release()
                with self._registry_lock:
                    snap = sess.get('_detail_snapshot')
                if isinstance(snap, dict):
                    return copy.deepcopy(snap)
        if self.db_store is not None:
            loaded = self.db_store.load_session(domain, session_id, max_turns=self._max_turns_per_session)
            if loaded is not None:
                return {
                    'domain': loaded['domain'],
                    'session_id': loaded['session_id'],
                    'our_party': loaded['our_party'],
                    'counterparty': loaded['counterparty'],
                    'turn_count': len(loaded['turns']),
                    'created_at': loaded['created_at'],
                    'updated_at': loaded['updated_at'],
                    'turns': copy.deepcopy(loaded['turns']),
                }
        return None

    def reset_session(self, domain: str, session_id: str, *, purge: bool = False) -> bool:
        with self.tester_jobs.resetting(domain, session_id):
            reset = self._reset_session(domain, session_id, purge=purge)
            # 重置期间该会话没有活动测试任务；调度器只在空闲且无排队时才真正淘汰。
            self._evict_dispatcher_session(domain, session_id)
            return reset

    def _reset_session(self, domain: str, session_id: str, *, purge: bool = False) -> bool:
        new_epoch = uuid.uuid4().hex[:8]
        with self._hold_existing_session_ref(domain, session_id) as sess:
            # 先确认持久化重置；写库失败时不得丢掉原有会话和回查记录。
            with sess['lock'] if sess is not None else nullcontext():
                existed_db = False
                if self.db_store is not None:
                    existed_db = self.db_store.reset_session(domain, session_id, new_epoch, purge=purge)
                if sess is not None:
                    sess['state'] = None
                    sess['history'] = []
                    sess['states_by_date'].clear()
                    sess['histories_by_date'].clear()
                    sess.pop('money_prices_by_date', None)
                    sess.pop('_image_inputs', None)
                    sess.pop('im_last_order', None)
                    sess['turns'] = []
                    sess['total_turns'] = 0
                    sess['session_epoch'] = new_epoch if self.db_store is None or existed_db else ''
                    sess['updated_at'] = utc_now_iso()
                    summary_snap = self._make_session_summary(sess)
                    detail_snap = self._make_session_detail(sess)
                    with self._registry_lock:
                        sess['_summary_snapshot'] = summary_snap
                        sess['_detail_snapshot'] = detail_snap
                        # PERF-P0-1: 仅当无其他等待/在途引用（active_refs <= 1）时才从注册表删除；
                        # 若另有线程正排队等待 sess['lock']，保留同锁实例就地清空，严禁拆锁破坏串行化。
                        if purge and self._sessions.get((domain, session_id)) is sess and int(sess.get('active_refs', 0)) <= 1:
                            del self._sessions[(domain, session_id)]
        with self._qidian_lock:
            self._im_session_barriers.pop((domain, session_id), None)
            self._im_inline_held.pop((domain, session_id), None)
        with self._repo_raw_msg_lock:
            stale_keys = [k for k in self._repo_raw_msg_emitted if k[0] == session_id]
            for sk in stale_keys:
                self._repo_raw_msg_emitted.pop(sk, None)
        return sess is not None or existed_db

    def _resolve_im_domain(self, self_id: str) -> str:
        """外部 IM 消息业务域：事件 domain（调用方已处理）→ QIDIAN_ACCOUNT_DOMAINS_JSON[self_id] → IM_DEFAULT_DOMAIN。"""
        try:
            acc = (self.source_auth.routing_snapshot().get('account_domains') or {}).get(self_id)
        except Exception:
            acc = None
        return acc if acc in ('spot_bond', 'money_market') else self.im_default_domain

    def receive_im_event(
        self,
        event: dict,
        *,
        authed_collector_id: str | None = None,
        header_collector_id: str | None = None,
    ) -> dict:
        """POST /v1/messages：多外部 IM 采集端并发推送单条消息事件（go-cqhttp / OneBot v11 风格），经总控路由裁决分发至 bond_parser 或 repo_parser。"""
        ev = normalize_event(event, identity_profile=self.active_identity_snapshot())
        if ev['ignored']:
            return {'accepted': True, 'ignored': True, 'post_type': ev['post_type']}
        body_cid = ev.get('collector_id')
        hdr_cid = (header_collector_id or '').strip() or None
        if authed_collector_id:
            if (body_cid and body_cid != authed_collector_id) or (hdr_cid and hdr_cid != authed_collector_id):
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            eff_cid = authed_collector_id
        else:
            eff_cid = body_cid or hdr_cid or f"im:{ev['self_id']}"
        ev['collector_id'] = eff_cid
        self._prepare_ingress_media(event, ev)
        _, key = legacy_scope(event, ev)
        with self._hold_sync_key_lock(key):
            prior = self._existing_ingress(event, ev, ordered=True)
            if not prior or prior.get('status') == 'awaiting_file':
                try:
                    return self._admit_im_event(event, ev, sync_key=key, barrier=prior)
                except StorageConflictError as exc:
                    if str(exc) != 'INGRESS_RECHECK':
                        raise
                    # 其他实例已在预检与登记之间认领同一消息。只按首收记录回查。
                    prior = self._existing_ingress(event, ev, ordered=True)
            if not prior or prior.get('status') == 'awaiting_file':
                raise StorageConflictError('INGRESS_RECHECK')
            if prior.get('status') == 'sync_pending':
                code, ack = self._admit_sync_event(event, event, ev, prior['session_id'], key, prior,
                                                   authed_collector_id, True)
                if code == 503:
                    raise StorageConflictError('SYNC_MESSAGE_BUSY')
                if code != 200:
                    raise ImEventError(ack['error'])
                return {**ack, 'status': 'duplicate' if ack['duplicate'] else 'processed',
                        'collector_id': eff_cid, 'message_seq': ev['message_seq']}
            return {'accepted': True, 'ignored': False, 'duplicate': True, 'raw_message_emitted': False,
                    'status': 'duplicate', 'collector_id': eff_cid, 'message_id': ev['message_id'],
                    'session_id': prior.get('session_id') or ev['session_id'], 'domain': prior['domain'],
                    'target_parser': DOMAIN_TO_PARSER[prior['domain']], 'direction': ev['direction'],
                    'message_type': ev['message_type'], 'self_id': ev['self_id'], 'time_ms': ev['time_ms'],
                    'message_seq': ev['message_seq']}

    def _admit_im_event(self, event, ev, *, sync_key, barrier=None):
        eff_cid = ev['collector_id']
        if barrier:
            if (barrier.get('repair') or {}).get('collector_id', eff_cid) != eff_cid:
                raise PermissionError('COLLECTOR_ID_MISMATCH')
            ev = {**ev, 'domain': barrier['domain'], 'target_parser': DOMAIN_TO_PARSER[barrier['domain']],
                  'message_seq': barrier['source_sequence']}
            ev['immutable_sha256'] = event_digest(ev)
        expected_digest = barrier['immutable_sha256'] if barrier else None
        peer_route_label = ' '.join(
            dict.fromkeys(
                str(x).strip()
                for x in (ev.get('peer_name'), ev.get('peer_id'), ev.get('self_name') or ev.get('self_id'))
                if x and str(x).strip()
            )
        )
        reply_txt_hint = str((ev.get('reply') or {}).get('text') or '').strip() if isinstance(ev.get('reply'), dict) else ''
        route_raw_text = f"{ev['raw_text']}\n{reply_txt_hint}".strip() if reply_txt_hint else ev['raw_text']
        decision = self.decide_parser_route(
            explicit_parser=ev.get('target_parser'),
            explicit_domain=ev.get('domain'),
            collector_id=eff_cid,
            source_id=f"im:{ev['self_id']}",
            account_id=ev['self_id'],
            our_party=ev.get('self_name') or ev['self_id'],
            session_id=ev['session_id'],
            conversation_id=ev['session_id'],
            group_id=ev.get('group_id'),
            group_name=ev.get('group_name'),
            peer_id=ev.get('peer_id'),
            peer_name=peer_route_label or ev.get('peer_name'),
            raw_text=route_raw_text,
            fallback_domain=self.im_default_domain,
            im_order=(ev['time_ms'], ev['message_seq']),
            im_reply_id=(ev.get('reply') or {}).get('internal_id'),
        )
        domain = decision.domain
        route_dec_dict = decision.to_dict()
        self.parser_router.record_dispatch(
            decision,
            protocol='im_event',
            self_id=ev['self_id'],
            session_id=ev['session_id'],
            message_id=ev['message_id'],
        )
        payload = build_dispatch_payload(
            ev,
            domain,
            route_decision=route_dec_dict,
            identity_profile=self.active_identity_snapshot(),
        )
        if domain == 'money_market':
            try:
                rule = self._money_deal_rule(event)
            except ValueError:
                raise ImEventError('DEAL_CONDITION_RULE_INVALID') from None
            if rule:
                payload['deal_condition_rule'] = rule
        self.normalize_inbound_message(payload)
        ack = {
            'accepted': True,
            'ignored': False,
            'duplicate': False,
            'raw_message_emitted': False,
            'status': 'queued',
            'collector_id': eff_cid,
            'self_id': ev['self_id'],
            'message_id': ev['message_id'],
            'message_type': ev['message_type'],
            'direction': ev['direction'],
            'session_id': ev['session_id'],
            'domain': domain,
            'target_parser': decision.target_parser,
            'route_decision': route_dec_dict,
            'time_ms': ev['time_ms'],
            'message_seq': ev['message_seq'],
        }
        mid = ev['internal_message_id']
        sha = ev['immutable_sha256']
        sess_key = (domain, ev['session_id'])
        if self.im_atomic_file_check and ev['attachments']:
            _verified_list, failed_files = self._verify_attachments_list(ev['attachments'])
            if failed_files:
                req_fids = [str(f.get('file_id') or '') for f in failed_files if f.get('file_id')]
                reason_str = 'ATTACHMENT_FILE_VERIFY_FAILED:' + ','.join(
                    f"{f.get('file_id') or '?'}:{f.get('reason') or 'VERIFY_FAILED'}" for f in failed_files
                )
                missing = [item['index'] for item in failed_files]
                guard = {'missing': missing, 'digest': repair_digest(ev, missing, ev['message_seq']),
                         'collector_id': eff_cid}
                if self.db_store is not None:
                    b_state = self.db_store.record_im_file_barrier(
                        source_id=f"im:{ev['self_id']}",
                        message_id=mid,
                        domain=domain,
                        session_id=ev['session_id'],
                        immutable_sha256=sha,
                        occurred_at_ms=ev['time_ms'],
                        source_sequence=ev['message_seq'],
                        required_file_ids=req_fids,
                        reason=reason_str,
                        dispatch_payload=None,
                        repair=guard, barrier_digest=expected_digest, sync_key=sync_key,
                    )
                    if b_state == 'duplicate':
                        return {**ack, 'duplicate': True, 'status': 'duplicate'}
                else:
                    with self._qidian_lock:
                        prev_sha = self._qidian_messages.get(mid)
                        if prev_sha is not None:
                            if prev_sha != sha:
                                raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                            return {**ack, 'duplicate': True, 'status': 'duplicate'}
                        self._im_session_barriers.setdefault(sess_key, {})[mid] = (
                            int(ev['time_ms']),
                            int(ev['message_seq']),
                        )
                        with self._repo_raw_msg_lock:
                            self._put_lru(self._sync_receipts, mid, {
                                'domain': domain, 'session_id': ev['session_id'], 'immutable_sha256': sha,
                                'source_sequence': ev['message_seq'], 'status': 'awaiting_file', 'repair': guard,
                            }, self._max_qidian_cache)
                self.logger.warning(
                    '[IM-ROLLBACK] self=%s session=%s mid=%s time_ms=%s seq=%s failed_files=%s',
                    ev['self_id'],
                    ev['session_id'],
                    ev['message_id'],
                    ev['time_ms'],
                    ev['message_seq'],
                    failed_files,
                )
                raise ImAttachmentRollbackError(
                    failed_files,
                    message_id=ev['message_id'],
                    session_id=ev['session_id'],
                    domain=domain,
                    time_ms=ev['time_ms'],
                    message_seq=ev['message_seq'],
                )

        if domain == 'money_market':
            payload['_repo_raw_event'] = build_repo_raw_event(event, ev)
        if self.db_store is not None:
            state = self.db_store.enqueue_im_message(
                source_id=f"im:{ev['self_id']}",
                message_id=mid,
                domain=domain,
                session_id=ev['session_id'],
                immutable_sha256=sha,
                occurred_at_ms=ev['time_ms'],
                source_sequence=ev['message_seq'],
                dispatch_payload=payload,
                available_at_ms=epoch_ms_now() + self.im_reorder_window_ms,
                sync_key=sync_key, barrier_digest=expected_digest,
            )
            ack['status'] = state
            ack['duplicate'] = state == 'duplicate'
            if state != 'duplicate' and domain == 'money_market':
                raw_dlvs = self.emit_repo_raw_message_once(
                    payload['_repo_raw_event'],
                    session_id=ev['session_id'],
                    seq_hint=ev['message_seq'],
                )
                ack['raw_message_emitted'] = len(raw_dlvs) > 0
            if state == 'queued':
                self._bg_coordinator.parse_wakeup.notify_all()
            self.logger.info(
                '[IM-INGRESS] self=%s session=%s mid=%s time_ms=%s seq=%s dir=%s status=%s',
                ev['self_id'], ev['session_id'], ev['message_id'], ev['time_ms'], ev['message_seq'], ev['direction'], state,
            )
            return ack
        ready_to_drain: list[tuple[int, int, str, str, dict]] = []
        queued_behind_barrier = False
        with self._qidian_lock:
            barriers = self._im_session_barriers.get(sess_key)
            if barriers and mid in barriers:
                barriers.pop(mid, None)
                if not barriers:
                    self._im_session_barriers.pop(sess_key, None)
            prev_sha = self._qidian_messages.get(mid)
            if prev_sha is not None:
                if prev_sha != sha:
                    raise MessageIdConflictError('MESSAGE_ID_CONTENT_CONFLICT')
                return {**ack, 'duplicate': True, 'status': 'duplicate'}
            self._put_lru(self._qidian_messages, mid, sha, self._max_qidian_cache)
            with self._repo_raw_msg_lock:
                self._put_lru(self._sync_receipts, mid, {
                    'domain': domain, 'session_id': ev['session_id'], 'immutable_sha256': sha,
                    'source_sequence': ev['message_seq'], 'status': 'queued',
                }, self._max_qidian_cache)
            cur_order = (int(ev['time_ms']), int(ev['message_seq']))
            active_barriers = self._im_session_barriers.get(sess_key) or {}
            min_barrier = min(active_barriers.values()) if active_barriers else None
            held_list = self._im_inline_held.setdefault(sess_key, [])
            if min_barrier is not None and min_barrier <= cur_order:
                held_list.append((cur_order[0], cur_order[1], mid, sha, payload))
                held_list.sort(key=lambda x: (x[0], x[1]))
                queued_behind_barrier = True
            else:
                candidates = [*held_list, (cur_order[0], cur_order[1], mid, sha, payload)]
                candidates.sort(key=lambda x: (x[0], x[1]))
                still_held: list[tuple[int, int, str, str, dict]] = []
                for item in candidates:
                    if min_barrier is not None and (item[0], item[1]) >= min_barrier:
                        still_held.append(item)
                    else:
                        ready_to_drain.append(item)
                if still_held:
                    self._im_inline_held[sess_key] = still_held
                else:
                    self._im_inline_held.pop(sess_key, None)
        if domain == 'money_market':
            raw_dlvs = self.emit_repo_raw_message_once(
                payload['_repo_raw_event'],
                session_id=ev['session_id'],
                seq_hint=ev['message_seq'],
            )
            ack['raw_message_emitted'] = len(raw_dlvs) > 0
        if queued_behind_barrier:
            return {**ack, 'status': 'queued', 'queued_behind_barrier': True}
        for idx_d, (_t_ms, _seq_n, item_mid, _item_sha, item_payload) in enumerate(ready_to_drain):
            try:
                self.parse_message(item_payload)
            except BaseException:
                with self._qidian_lock:
                    self._qidian_messages.pop(item_mid, None)
                    with self._repo_raw_msg_lock:
                        self._sync_receipts.pop(item_mid, None)
                    rem = ready_to_drain[idx_d + 1 :]
                    if rem:
                        existing_held = self._im_inline_held.setdefault(sess_key, [])
                        existing_held.extend(rem)
                        existing_held.sort(key=lambda x: (x[0], x[1]))
                raise
        return {**ack, 'status': 'processed'}

    def receive_im_file(
        self,
        content_type: str,
        body: bytes,
        query: dict,
        headers: dict[str, str] | None = None,
    ) -> dict:
        """POST /v1/files：转存对话里的图片/语音/视频/文件，严格校验 sha256/size 并返回 file_id。"""
        upload = parse_upload(content_type, body, query, headers=headers)
        out = self.media_store.save(upload)
        if self.db_store is not None:
            released = self.db_store.release_im_messages_awaiting_file(out['file_id'], self.media_store.verify)
            if released > 0:
                out['released_awaiting_messages'] = released
                self._bg_coordinator.parse_wakeup.notify_all()
        self.logger.info('[IM-FILE] file_id=%s type=%s size=%s duplicate=%s', out['file_id'], out['type'], out['size'], out['duplicate'])
        return out

    def receive_qidian_batch(
        self,
        body: dict,
        *,
        authed_source_id: str | None = None,
        default_domain: str = 'money_market',
        ingest_mode: str | None = None,
    ) -> tuple[int, dict, dict[str, str]]:
        """兼容 QTrade / 企点 `windows_reader` 标准 `POST /v1/qidian/batches` (`huaxia.qidian.v1`) 协议入口。"""
        if not isinstance(body, dict) or body.get('protocol') != 'huaxia.qidian.v1':
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}
        source_id = body.get('source_id')
        if not isinstance(source_id, str) or not source_id.strip() or len(source_id) > 255:
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}
        if authed_source_id is not None and source_id != authed_source_id:
            return 422, {'error': 'QIDIAN_SOURCE_MISMATCH'}, {}

        batch_id = body.get('batch_id')
        if not isinstance(batch_id, str) or not re.fullmatch(r'[a-f0-9]{32}', batch_id):
            return 422, {'error': 'BATCH_ID_INVALID'}, {}

        status = body.get('status')
        if not isinstance(status, dict) or any(
            k not in status or (status[k] is not None and type(status[k]) is not bool)
            for k in ('client_running', 'logged_in', 'online')
        ):
            return 422, {'error': 'CLIENT_STATUS_INVALID'}, {}
        if 'account_id' not in status or (status['account_id'] is not None and (not isinstance(status['account_id'], str) or not status['account_id'].strip())):
            return 422, {'error': 'CLIENT_ACCOUNT_INVALID'}, {}
        if not isinstance(status.get('capture_status'), str) or not re.fullmatch(r'[a-z][a-z0-9_]{0,63}', status['capture_status']):
            return 422, {'error': 'CAPTURE_STATUS_INVALID'}, {}
        try:
            obs = datetime.fromisoformat(str(status['observed_at']).replace('Z', '+00:00'))
            if obs.utcoffset() != timedelta(0):
                raise ValueError
        except Exception:
            return 422, {'error': 'OBSERVED_AT_INVALID'}, {}

        messages = body.get('messages')
        if not isinstance(messages, list) or len(messages) > 100:
            return 422, {'error': 'QIDIAN_BATCH_SIZE_INVALID'}, {}

        normalized_msgs: list[dict] = []
        msg_hashes: list[tuple[str, str]] = []
        intra_batch_shas: dict[str, str] = {}
        for m in messages:
            if not isinstance(m, dict):
                return 422, {'error': 'MESSAGE_OBJECT_REQUIRED'}, {}
            for req_k in ('message_id', 'conversation_id', 'source_account_id', 'sender_id', 'message_time'):
                if not isinstance(m.get(req_k), str) or not m[req_k].strip():
                    return 422, {'error': f'{req_k.upper()}_REQUIRED'}, {}
            raw_conv_type = m.get('conversation_type')
            if raw_conv_type is None:
                eff_conv_type = 'single'
            elif isinstance(raw_conv_type, str) and raw_conv_type in ('single', 'group', 'private'):
                eff_conv_type = 'group' if raw_conv_type == 'group' else 'single'
            else:
                return 422, {'error': 'CONVERSATION_TYPE_INVALID'}, {}

            try:
                raw_mt = m['message_time'].strip()
                if 'T' not in raw_mt and 't' not in raw_mt and ' ' not in raw_mt:
                    raise ValueError('MESSAGE_TIME_NOT_DATETIME')
                parsed_mt = datetime.fromisoformat(raw_mt.replace('Z', '+00:00'))
                if parsed_mt.tzinfo is None or parsed_mt.utcoffset() is None:
                    raise ValueError('MESSAGE_TIME_TZ_REQUIRED')
                _ = _instant(m)
            except Exception:
                return 422, {'error': 'MESSAGE_TIME_INVALID'}, {}

            if m.get('message_direction') not in ('sent', 'received'):
                return 422, {'error': 'MESSAGE_DIRECTION_INVALID'}, {}
            if not isinstance(m.get('raw_text'), str) or len(m['raw_text']) > 16000:
                return 422, {'error': 'RAW_TEXT_INVALID'}, {}
            if type(m.get('source_text_complete')) is not bool:
                return 422, {'error': 'SOURCE_QUALITY_NOT_BOOLEAN'}, {}
            if 'source_sequence' in m and m['source_sequence'] is not None:
                if type(m['source_sequence']) is not int or not (-(1 << 63) <= m['source_sequence'] < (1 << 63)):
                    return 422, {'error': 'SOURCE_SEQUENCE_INVALID'}, {}
            raw_ct = m.get('content_type', 'text')
            if raw_ct not in ('text', 'image', 'mixed'):
                return 422, {'error': 'MESSAGE_CONTENT_TYPE_INVALID'}, {}
            attachments = m.get('original_images', [])
            if not isinstance(attachments, list) or len(attachments) > 16:
                return 422, {'error': 'IMAGE_LIST_INVALID'}, {}
            for img in attachments:
                if not isinstance(img, dict) or not isinstance(img.get('status'), str) or not img['status']:
                    return 422, {'error': 'IMAGE_STATUS_INVALID'}, {}
                if img['status'] == 'available':
                    try:
                        img_bytes = base64.b64decode(img['data_base64'], validate=True)
                    except Exception:
                        return 422, {'error': 'IMAGE_BYTES_INVALID'}, {}
                    if not img_bytes or type(img.get('size_bytes')) is not int or len(img_bytes) != img['size_bytes'] or hashlib.sha256(img_bytes).hexdigest() != img.get('sha256'):
                        return 422, {'error': 'IMAGE_IDENTITY_MISMATCH'}, {}

            eff_ct = raw_ct
            if attachments and eff_ct == 'text':
                eff_ct = 'mixed' if m['raw_text'].strip() else 'image'
            if m.get('reply_snapshot') is not None and (
                not isinstance(m['reply_snapshot'], dict)
                or not isinstance(m['reply_snapshot'].get('raw_text', ''), str)
                or len(m['reply_snapshot'].get('raw_text', '') or '') > 16000
            ):
                return 422, {'error': 'REPLY_SNAPSHOT_INVALID'}, {}
            if m.get('vision') is not None and m['vision'] not in ('on', 'off', 'auto'):
                return 422, {'error': 'VISION_MODE_INVALID'}, {}

            msha = compute_immutable_message_sha256(m)
            mid = m['message_id']
            if mid in intra_batch_shas and intra_batch_shas[mid] != msha:
                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
            intra_batch_shas[mid] = msha
            msg_hashes.append((mid, msha))
            normalized_msgs.append({**m, '_eff_content_type': eff_ct, '_eff_conv_type': eff_conv_type})

        eff_mode = str(ingest_mode or body.get('ingest_mode') or self.qidian_ingest_mode or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'QIDIAN_INGEST_MODE_INVALID'}, {}
        if eff_mode == 'async' and self.db_store is None:
            return 422, {'error': 'ASYNC_INGEST_REQUIRES_DATABASE'}, {}

        db_src_dom = self.db_store.get_collector_source_domain(source_id) if self.db_store is not None else None
        own_id_prof = self.active_identity_snapshot()
        msg_entries: list[dict] = []
        for m, (mid, msha) in zip(normalized_msgs, msg_hashes):
            eff_ct = m['_eff_content_type']
            attachments = m.get('original_images') or []
            has_text = bool((m.get('raw_text') or '').strip())
            sess_id = f"{m['source_account_id']}-{m['conversation_id']}"
            # 保持同一会话 sent/received 两端 counterparty 一致，避免交替写入 conversation_id 与 sender_id 引发误报 DIALOG_PARTY_MISMATCH
            peer = m['conversation_id'].strip() or m['sender_id']
            r_dir, r_role = resolve_sender_party(
                sender_id=m['sender_id'],
                sender_name=m.get('sender_name'),
                sender_org=m.get('sender_org'),
                self_id=m['source_account_id'],
                raw_role=m['message_direction'],
                our_party=m['source_account_id'],
                counterparty=peer,
                profile=own_id_prof,
            )
            eff_dir = r_dir if r_dir in ('sent', 'received') else m['message_direction']
            eff_party_role = (
                r_role
                if r_role != 'unknown'
                else ('own_trader' if eff_dir == 'sent' else 'counterparty')
            )
            peer_hint = peer
            explicit_dom = m.get('domain') or body.get('domain') or db_src_dom
            explicit_tp = m.get('target_parser') or m.get('parser') or body.get('target_parser')
            if explicit_dom or explicit_tp or source_id in (self.parser_router.config_snapshot().get('collector_routes') or {}) or m['source_account_id'] in (self.parser_router.config_snapshot().get('account_routes') or {}):
                q_dec = self.decide_parser_route(
                    explicit_parser=str(explicit_tp) if explicit_tp is not None else None,
                    explicit_domain=str(explicit_dom) if explicit_dom is not None else None,
                    collector_id=source_id,
                    source_id=source_id,
                    account_id=m['source_account_id'],
                    our_party=m['source_account_id'],
                    session_id=sess_id,
                    conversation_id=m['conversation_id'],
                    peer_name=peer_hint,
                    raw_text=m.get('raw_text') or '',
                    fallback_domain=self.source_auth.resolve_domain(
                        source_id=source_id,
                        source_account_id=m['source_account_id'],
                        explicit_domain=None,
                        fallback_domain=default_domain,
                    ),
                )
            else:
                resolved_fb = self.source_auth.resolve_domain(
                    source_id=source_id,
                    source_account_id=m['source_account_id'],
                    explicit_domain=None,
                    fallback_domain=default_domain,
                )
                q_dec = RouteDecision(
                    target_parser=DOMAIN_TO_PARSER[resolved_fb],
                    domain=resolved_fb,
                    matched_layer='L7_DEFAULT',
                    reason=f'企点采集席位 {source_id} 默认路由 -> {DOMAIN_TO_PARSER[resolved_fb]}',
                    collector_id=source_id,
                    confidence=1.0,
                )
            dom = q_dec.domain
            if dom == 'money_market':
                try:
                    validate_deal_condition_rule(m.get('deal_condition_rule'))
                except ValueError:
                    return 422, {'error': 'DEAL_CONDITION_RULE_INVALID'}, {}
            self.parser_router.record_dispatch(
                q_dec,
                protocol='qidian_batch',
                self_id=m['source_account_id'],
                session_id=sess_id,
                message_id=mid,
            )
            occ_ms = int(_instant(m).timestamp() * 1000)
            seq_val = m.get('source_sequence')
            seq_int = seq_val if isinstance(seq_val, int) and not isinstance(seq_val, bool) else 0
            disp_obj = None
            if has_text or eff_ct in ('image', 'mixed') or bool(attachments):
                imgs_avail = bool(attachments) and all(isinstance(im, dict) and im.get('status') == 'available' for im in attachments)
                disp_obj = {
                    'domain': dom,
                    'message_id': mid,
                    'session_id': sess_id,
                    'conversation_id': m['conversation_id'],
                    'conversation_type': m['_eff_conv_type'],
                    'our_party': m['source_account_id'],
                    'self_id': m['source_account_id'],
                    'counterparty': peer,
                    'sender_id': m['sender_id'],
                    'message_direction': eff_dir,
                    'sender_party_role': eff_party_role,
                    'message_time': m['message_time'],
                    'content_type': eff_ct,
                    'raw_text': m['raw_text'],
                    'images_present': imgs_avail,
                    'original_images': attachments,
                    'source_text_complete': m['source_text_complete'],
                    'source_sequence': m.get('source_sequence'),
                    'reply_to_message_id': m.get('reply_to_message_id'),
                    'reply_reference': m.get('reply_reference'),
                    'collector_id': source_id,
                    'route_decision': q_dec.to_dict(),
                }
                if own_id_prof != DEFAULT_OWN_IDENTITY_PROFILE:
                    disp_obj['identity_profile'] = own_id_prof
                for opt_k in ('sender_name', 'sender_org', 'reply_snapshot', 'vision', 'ocr_output',
                              'target_quote_id', 'target_ordinal', 'reference_source_account_id',
                              'target_record_id', 'collateral_record_id', 'list_revision',
                              'reference_conversation_id', 'reference_counterparty_id', 'counterparty_id', 'deal_condition_rule'):
                    if m.get(opt_k) is not None:
                        disp_obj[opt_k] = m[opt_k]
            msg_entries.append({
                'message_id': mid,
                'immutable_sha256': msha,
                'legacy_message_digests': tuple(legacy_message_digests(m)),
                'domain': dom,
                'session_id': sess_id,
                'occurred_at_ms': occ_ms,
                'source_sequence': seq_int,
                'dispatch_payload': disp_obj,
            })

        batch_canon = hashlib.sha256(json.dumps(body, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
        ack_body: dict = {'protocol': 'huaxia.qidian.v1', 'source_id': source_id, 'batch_id': batch_id, 'accepted': True}
        ack_headers = {'X-Huaxia-Batch-ID': batch_id}
        bkey = (source_id, batch_id)
        observed_iso = str(status['observed_at'])

        while True:
            wait_ev: threading.Event | None = None
            claimed_inflight_mids: list[tuple[str, str]] = []
            already_known_mids: set[str] = set()
            with self._qidian_lock:
                if bkey in self._qidian_batches:
                    if self._qidian_batches[bkey] != batch_canon:
                        return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                    self._qidian_batches.move_to_end(bkey)
                    return 200, ack_body, ack_headers

                inflight_hit = self._qidian_inflight_batches.get(bkey)
                if inflight_hit is not None:
                    if inflight_hit[0] != batch_canon:
                        return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                    wait_ev = inflight_hit[1]
                else:
                    msg_wait_ev: threading.Event | None = None
                    for mid, msha in msg_hashes:
                        prev_sha = self._qidian_messages.get(mid)
                        if prev_sha is not None:
                            if prev_sha != msha:
                                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
                            already_known_mids.add(mid)
                            continue
                        inflight_m = self._qidian_inflight_messages.get(mid)
                        if inflight_m is not None:
                            if inflight_m[0] != msha:
                                return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}
                            msg_wait_ev = inflight_m[1]
                            break
                    if msg_wait_ev is not None:
                        wait_ev = msg_wait_ev
                    else:
                        done_ev = threading.Event()
                        self._qidian_inflight_batches[bkey] = (batch_canon, done_ev)
                        seen_claim: set[str] = set()
                        for mid, msha in msg_hashes:
                            if mid in already_known_mids or mid in seen_claim:
                                continue
                            seen_claim.add(mid)
                            self._qidian_inflight_messages[mid] = (msha, done_ev)
                            claimed_inflight_mids.append((mid, msha))
                        break

            if wait_ev is not None:
                wait_ev.wait(timeout=360.0)

        # PERF-P0-2: 释放 self._qidian_lock 后再执行数据库事务、原始 MQ/Kafka 发布与解析，避免慢 I/O 阻塞其他批次。
        try:
            if self.db_store is not None:
                try:
                    db_prep = self.db_store.precheck_or_enqueue_qidian_batch(
                        source_id=source_id,
                        batch_id=batch_id,
                        payload_sha256=batch_canon,
                        status_meta=dict(status),
                        observed_iso=observed_iso,
                        msg_entries=msg_entries,
                        ingest_mode=eff_mode,
                    )
                except BatchIdConflictError:
                    return 409, {'error': 'BATCH_ID_CONFLICT'}, {}
                except MessageIdConflictError:
                    return 409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'}, {}

                if db_prep['duplicate_batch']:
                    with self._qidian_lock:
                        self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                    return 200, ack_body, ack_headers

                to_dispatch = list(db_prep['to_dispatch'])
                new_entries = list(db_prep['new_entries'])
                new_msg_hashes = [(e['message_id'], e['immutable_sha256']) for e in new_entries]

                if eff_mode == 'async':
                    new_mids_set = {e['message_id'] for e in new_entries}
                    for raw_m, ent in zip(normalized_msgs, msg_entries):
                        if ent['domain'] == 'money_market' and ent['message_id'] in new_mids_set:
                            self.emit_repo_raw_message_once(raw_m, session_id=ent['session_id'], seq_hint=ent['source_sequence'] or 1)
                    self._bg_coordinator.parse_wakeup.notify_all()
                    with self._qidian_lock:
                        self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                        for mid, msha in new_msg_hashes:
                            self._put_lru(self._qidian_messages, mid, msha, self._max_qidian_cache)
                        prev_st = self._qidian_status.get(source_id)
                        prev_obs = None
                        if prev_st and prev_st.get('observed_at'):
                            try:
                                prev_obs = datetime.fromisoformat(str(prev_st['observed_at']).replace('Z', '+00:00'))
                            except Exception:
                                prev_obs = None
                        if prev_obs is None or obs >= prev_obs:
                            self._put_lru(self._qidian_status, source_id, dict(status), self._max_sessions)
                    return 200, {**ack_body, 'ingest_mode': 'async', 'queued_messages': len(to_dispatch)}, ack_headers
            else:
                to_dispatch = []
                new_entries = []
                new_msg_hashes = []
                seen_in_batch: set[str] = set()
                for entry in msg_entries:
                    mid = entry['message_id']
                    msha = entry['immutable_sha256']
                    if mid in already_known_mids or mid in seen_in_batch:
                        continue
                    seen_in_batch.add(mid)
                    new_entries.append(entry)
                    new_msg_hashes.append((mid, msha))
                    if entry['dispatch_payload'] is not None:
                        to_dispatch.append(entry['dispatch_payload'])

            new_sync_mids = {m_id for m_id, _ in new_msg_hashes}
            for raw_m, ent in zip(normalized_msgs, msg_entries):
                if ent['domain'] == 'money_market' and ent['message_id'] in new_sync_mids:
                    self.emit_repo_raw_message_once(raw_m, session_id=ent['session_id'], seq_hint=ent['source_sequence'] or 1)
            if to_dispatch:
                to_dispatch.sort(
                    key=lambda item: (
                        _instant(item),
                        item.get('source_sequence') if isinstance(item.get('source_sequence'), int) and not isinstance(item.get('source_sequence'), bool) else 0,
                    )
                )
                self.parse_batch(to_dispatch, default_domain=default_domain, reset_before=False)

            if self.db_store is not None:
                self.db_store.finalize_sync_qidian_batch(
                    source_id=source_id,
                    batch_id=batch_id,
                    payload_sha256=batch_canon,
                    message_count=len(msg_entries),
                    status_meta=dict(status),
                    observed_iso=observed_iso,
                    new_entries=new_entries,
                )

            with self._qidian_lock:
                self._put_lru(self._qidian_batches, bkey, batch_canon, self._max_qidian_cache)
                for mid, msha in new_msg_hashes:
                    self._put_lru(self._qidian_messages, mid, msha, self._max_qidian_cache)
                prev_st = self._qidian_status.get(source_id)
                prev_obs = None
                if prev_st and prev_st.get('observed_at'):
                    try:
                        prev_obs = datetime.fromisoformat(str(prev_st['observed_at']).replace('Z', '+00:00'))
                    except Exception:
                        prev_obs = None
                if prev_obs is None or obs >= prev_obs:
                    self._put_lru(self._qidian_status, source_id, dict(status), self._max_sessions)
        finally:
            with self._qidian_lock:
                self._qidian_inflight_batches.pop(bkey, None)
                for mid, _ in claimed_inflight_mids:
                    cur = self._qidian_inflight_messages.get(mid)
                    if cur is not None and cur[1] is done_ev:
                        self._qidian_inflight_messages.pop(mid, None)
                done_ev.set()

        return 200, ack_body, ack_headers

    def receive_webhook_messages(
        self,
        body: dict,
        *,
        raw_bytes: bytes = b'',
        timestamp_hdr: str | None = None,
        signature_hdr: str | None = None,
        ingest_mode: str = 'sync',
    ) -> tuple[int, dict]:
        """通用第三方系统/OMS 上游 Webhook 接入端点（支持 HMAC-SHA256 验签、单条/批量与同步/异步模式）。"""
        if self.upstream_webhook_secret:
            ok_sig, reason = verify_webhook_signature(
                self.upstream_webhook_secret,
                raw_bytes,
                timestamp_hdr,
                signature_hdr,
            )
            if not ok_sig:
                return 401, {'error': reason}

        source_id = str(body.get('source_id') or 'webhook-external').strip() or 'webhook-external'
        eff_mode = str(ingest_mode or body.get('ingest_mode') or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'WEBHOOK_INGEST_MODE_INVALID'}

        raw_msgs = body.get('messages')
        is_single = False
        if raw_msgs is None:
            is_single = True
            raw_msgs = [body]
        if not isinstance(raw_msgs, list) or not raw_msgs:
            return 422, {'error': 'WEBHOOK_MESSAGES_EMPTY'}

        prepared: list[dict] = []
        for idx, item in enumerate(raw_msgs, 1):
            if not isinstance(item, dict):
                return 422, {'error': f'INVALID_MESSAGE_AT_{idx}'}
            merged = dict(item)
            wh_our = str(merged.get('our_party') or merged.get('source_account_id') or '')
            wh_peer = str(merged.get('counterparty') or merged.get('counterparty_name') or '')
            wh_sid = str(merged.get('session_id') or merged.get('conversation_id') or '')
            wh_dec = self.decide_parser_route(
                explicit_parser=merged.get('target_parser') or merged.get('parser') or body.get('target_parser'),
                explicit_domain=merged.get('domain') or body.get('domain'),
                collector_id=source_id,
                source_id=source_id,
                account_id=wh_our or None,
                our_party=wh_our or None,
                session_id=wh_sid or None,
                conversation_id=wh_sid or None,
                peer_name=wh_peer or None,
                raw_text=str(merged.get('raw_text') or merged.get('content') or ''),
                fallback_domain='spot_bond',
            )
            self.parser_router.record_dispatch(
                wh_dec,
                protocol='webhook',
                self_id=wh_our or None,
                session_id=wh_sid or None,
                message_id=str(merged.get('message_id') or ''),
            )
            merged['domain'] = wh_dec.domain
            merged['collector_id'] = source_id
            merged['route_decision'] = wh_dec.to_dict()
            prepared.append(merged)

        if eff_mode == 'async':
            return self._enqueue_prepared_messages(source_id, prepared, body, raw_bytes)

        if is_single:
            return 200, self.parse_message(prepared[0])
        return 200, self.parse_batch(prepared, default_domain=prepared[0]['domain'])

    def _enqueue_prepared_messages(
        self, source_id: str, prepared: list[dict], body: dict, raw_bytes: bytes = b'',
    ) -> tuple[int, dict]:
        """分别完成渠道鉴权和逐条路由后，共用同一个持久队列入口。"""
        if self.db_store is None:
            return 422, {'error': 'ASYNC_INGEST_REQUIRES_DATABASE'}
        batch_id = hashlib.sha256((str(body.get('batch_id') or uuid.uuid4().hex)).encode('utf-8')).hexdigest()[:32]
        now_utc = utc_now_iso()
        entries = []
        for p_item in prepared:
            dom, sid, norm_m = self.normalize_inbound_message(p_item)
            p_disp = {**p_item, 'domain': dom, 'session_id': sid, 'message_id': norm_m['message_id'], 'message_time': norm_m['message_time']}
            try:
                occ_ms = int(_instant(norm_m).timestamp() * 1000)
            except Exception:
                occ_ms = epoch_ms_now()
            msha = hashlib.sha256(json.dumps(norm_m, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
            entries.append({
                'message_id': norm_m['message_id'],
                'immutable_sha256': msha,
                'domain': dom,
                'session_id': sid,
                'occurred_at_ms': occ_ms,
                'source_sequence': int(norm_m.get('source_sequence') or 0),
                'dispatch_payload': p_disp,
            })
        payload_sha = hashlib.sha256(raw_bytes or json.dumps(body, sort_keys=True, ensure_ascii=False).encode('utf-8')).hexdigest()
        try:
            prep_res = self.db_store.precheck_or_enqueue_qidian_batch(
                source_id=source_id,
                batch_id=batch_id,
                payload_sha256=payload_sha,
                status_meta={'client_running': True, 'logged_in': True, 'online': True, 'capture_status': 'webhook_ready', 'observed_at': now_utc},
                observed_iso=now_utc,
                msg_entries=entries,
                ingest_mode='async',
            )
        except StorageConflictError as ce:
            return 409, {'error': str(ce)}
        self._bg_coordinator.parse_wakeup.notify_all()
        return 202, {
            'accepted': True,
            'ingest_mode': 'async',
            'source_id': source_id,
            'batch_id': batch_id,
            'queued_messages': len(prep_res['to_dispatch']),
        }

    def receive_collector_messages(
        self,
        body: dict,
        *,
        authed_collector_id: str | None = None,
        header_collector_id: str | None = None,
        ingest_mode: str = 'sync',
    ) -> tuple[int, dict]:
        """POST /v1/collectors/messages：统一多采集端并发上报总控网关。

        同时兼容两类采集端报文：
        1. IM 事件流（单条 `post_type` 事件，或 `{"collector_id": "...", "events": [...]}`）；
        2. 标准化采集消息流（单条或 `{"collector_id": "...", "messages": [...]}`），由总控 `ParserMasterRouter`
           逐条裁决下发至 `bond_parser` 或 `repo_parser`，跨会话并发、同会话严格 FIFO 顺序执行。
        """
        raw_cid = str(body.get('collector_id') or body.get('source_id') or '').strip() or None
        hdr_cid = (header_collector_id or '').strip() or None
        if authed_collector_id:
            if (raw_cid and raw_cid != authed_collector_id) or (hdr_cid and hdr_cid != authed_collector_id):
                return 403, {'error': 'COLLECTOR_ID_MISMATCH'}
            eff_cid = authed_collector_id
        else:
            eff_cid = raw_cid or hdr_cid or 'collector-default'

        # 形态 A：IM 单条或批量 OneBot 事件
        if isinstance(body.get('events'), list) or 'post_type' in body:
            ev_list = body['events'] if isinstance(body.get('events'), list) else [body]
            if not ev_list:
                return 422, {'error': 'COLLECTOR_EVENTS_EMPTY'}
            acks = []
            bond_cnt = 0
            repo_cnt = 0
            for ev_item in ev_list:
                if not isinstance(ev_item, dict):
                    return 422, {'error': 'EVENT_OBJECT_REQUIRED'}
                ev_copy = dict(ev_item)
                ev_copy.setdefault('collector_id', eff_cid)
                if body.get('target_parser') and 'target_parser' not in ev_copy:
                    ev_copy['target_parser'] = body['target_parser']
                if body.get('domain') and 'domain' not in ev_copy:
                    ev_copy['domain'] = body['domain']
                ack = self.receive_im_event(
                    ev_copy,
                    authed_collector_id=authed_collector_id,
                    header_collector_id=eff_cid,
                )
                if ack.get('target_parser') == 'bond_parser':
                    bond_cnt += 1
                elif ack.get('target_parser') == 'repo_parser':
                    repo_cnt += 1
                acks.append(ack)
            if 'post_type' in body and not isinstance(body.get('events'), list):
                return 200, acks[0]
            return 200, {
                'accepted': True,
                'collector_id': eff_cid,
                'total_events': len(acks),
                'summary': {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt},
                'acks': acks,
            }

        # 形态 B：标准化采集端单条或批量消息
        eff_mode = str(ingest_mode or body.get('ingest_mode') or 'sync').strip().lower()
        if eff_mode not in ('sync', 'async'):
            return 422, {'error': 'COLLECTOR_INGEST_MODE_INVALID'}
        is_single = body.get('messages') is None
        raw_msgs = [body] if is_single else body.get('messages')
        if not isinstance(raw_msgs, list) or not raw_msgs:
            return 422, {'error': 'COLLECTOR_MESSAGES_EMPTY'}

        prepared: list[dict] = []
        decisions: list[dict] = []
        bond_cnt = 0
        repo_cnt = 0
        for idx, item in enumerate(raw_msgs, 1):
            if not isinstance(item, dict):
                return 422, {'error': f'INVALID_MESSAGE_AT_{idx}'}
            merged = dict(item)
            item_cid = str(merged.get('collector_id') or merged.get('source_id') or eff_cid).strip() or eff_cid
            if authed_collector_id and item_cid != authed_collector_id:
                return 403, {'error': 'COLLECTOR_ID_MISMATCH'}
            our_p = str(merged.get('our_party') or merged.get('source_account_id') or '').strip() or None
            peer_p = str(merged.get('counterparty') or merged.get('counterparty_name') or '').strip() or None
            sid_p = str(merged.get('session_id') or merged.get('conversation_id') or '').strip() or (
                build_session_pair_id(our_p, peer_p) if (our_p and peer_p) else None
            )
            dec = self.decide_parser_route(
                explicit_parser=merged.get('target_parser') or merged.get('parser') or body.get('target_parser'),
                explicit_domain=merged.get('domain') or body.get('domain'),
                collector_id=item_cid,
                source_id=item_cid,
                account_id=our_p,
                our_party=our_p,
                session_id=sid_p,
                conversation_id=str(merged.get('conversation_id') or sid_p or '') or None,
                group_id=str(merged.get('group_id') or '') or None,
                group_name=str(merged.get('group_name') or '') or None,
                peer_id=str(merged.get('peer_id') or '') or None,
                peer_name=peer_p,
                raw_text=str(merged.get('raw_text') if merged.get('raw_text') is not None else (merged.get('content') or '')),
                fallback_domain=None,
            )
            self.parser_router.record_dispatch(
                dec,
                protocol='collector_api',
                self_id=our_p,
                session_id=sid_p,
                message_id=str(merged.get('message_id') or ''),
            )
            if dec.target_parser == 'bond_parser':
                bond_cnt += 1
            else:
                repo_cnt += 1
            dec_dict = dec.to_dict()
            merged['domain'] = dec.domain
            merged['collector_id'] = item_cid
            merged['route_decision'] = dec_dict
            decisions.append(dec_dict)
            prepared.append(merged)

        if eff_mode == 'async':
            code, res_async = self._enqueue_prepared_messages(eff_cid, prepared, body)
            if code in (200, 202):
                res_async['collector_id'] = eff_cid
                res_async['summary'] = {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt}
                res_async['route_decisions'] = decisions
            return code, res_async

        if is_single:
            out_one = self.parse_message(prepared[0])
            return 200, out_one
        batch_out = self.parse_batch(prepared, default_domain=prepared[0]['domain'], reset_before=False)
        batch_out['collector_id'] = eff_cid
        batch_out['summary'] = {'bond_parser_count': bond_cnt, 'repo_parser_count': repo_cnt}
        return 200, batch_out

    def db_stats_snapshot(self) -> dict:
        if self.db_store is None:
            return {'enabled': False, 'dialect': 'memory', 'target': 'in-process-ordered-dict'}
        return self.db_store.stats_snapshot()

    def collector_sources_snapshot(self) -> dict:
        sources = self.db_store.list_collector_sources() if self.db_store is not None else [
            {'source_id': sid, **st} for sid, st in self._qidian_status.items()
        ]
        return {
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'routing': self.source_auth.routing_snapshot(),
            'parser_router': self.parser_router.config_snapshot(),
            'active_collectors': self.parser_router.collectors_snapshot(),
            'sources': sources,
        }

    def update_source_routing(self, payload: dict) -> dict:
        snap = self.source_auth.update_routing(
            source_domains=payload.get('source_domains'),
            account_domains=payload.get('account_domains'),
            default_domain=payload.get('default_domain'),
        )
        self.parser_router.update_config(
            {
                'source_domains': payload.get('source_domains'),
                'account_domains': payload.get('account_domains'),
            }
        )
        if 'qidian_ingest_mode' in payload and payload['qidian_ingest_mode']:
            qm = str(payload['qidian_ingest_mode']).strip().lower()
            if qm not in ('sync', 'async'):
                raise ValueError('QIDIAN_INGEST_MODE_INVALID')
            self.qidian_ingest_mode = qm
        if self.db_store is not None:
            self.db_store.save_config('source_routing', snap)
            self.db_store.save_config('router_config', self.parser_router.config_snapshot())
            if isinstance(payload.get('source_domains'), dict):
                for sid, dom in payload['source_domains'].items():
                    if str(sid).strip():
                        self.db_store.set_collector_source_domain(str(sid).strip(), str(dom).strip().lower() if dom else None)
        return {'updated': True, 'qidian_ingest_mode': self.qidian_ingest_mode, 'routing': snap}

    def router_config_snapshot(self) -> dict:
        return {
            'router': self.parser_router.config_snapshot(),
            'collectors': self.parser_router.collectors_snapshot(),
        }

    def update_router_config(self, payload: dict) -> dict:
        cfg = self.parser_router.update_config(payload, source_auth=self.source_auth)
        if self.db_store is not None:
            self.db_store.save_config('router_config', cfg)
            if isinstance(payload.get('collector_routes'), dict):
                for cid, target in payload['collector_routes'].items():
                    cid_s = str(cid).strip()
                    if cid_s and '*' not in cid_s and '?' not in cid_s:
                        dom_val = PARSER_TO_DOMAIN.get(normalize_parser_target(target) or '')
                        self.db_store.set_collector_source_domain(cid_s, dom_val)
        return {'updated': True, 'router': cfg}

    def meta_snapshot(self) -> dict:
        return {
            'status': 'ok',
            'service': 'huaxia-msg-receiver',
            'architecture': 'separated-frontend-backend',
            'default_domain': (os.environ.get('DEFAULT_DOMAIN') or 'spot_bond').strip().lower(),
            'demo_step_delay_ms': int(os.environ.get('DEMO_STEP_DELAY_MS') or '2000'),
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'database': self.db_stats_snapshot(),
            'workflows': self.workflows_config_snapshot()['workflows'],
            'downstream': self.pusher.stats_snapshot(),
        }

    def health_snapshot(self) -> dict:
        if self.db_store is not None:
            db_snap = self.db_store.stats_snapshot()
            sess_cnt = db_snap['tables'].get('hx_sessions', 0)
        else:
            db_snap = {'enabled': False, 'dialect': 'memory'}
            with self._registry_lock:
                sess_cnt = len(self._sessions)
        with self._metrics_lock:
            total = self._total_parsed
            peak = self._peak_parallel_sessions
        if self.db_store is not None:
            total = max(total, db_snap.get('tables', {}).get('hx_messages', 0))
        wf_snap = self.workflows_config_snapshot()['workflows']
        return {
            'service': 'huaxia-msg-receiver',
            'status': 'ok',
            'llm_enabled': self.llm_enabled,
            'im_atomic_file_check': self.im_atomic_file_check,
            'engine_mode': self.engine_mode,
            'spot_dify_connected': self.spot_dify is not None,
            'money_dify_connected': self.money_dify is not None,
            'spot_active_driver': wf_snap['spot_bond']['active_driver'],
            'money_active_driver': wf_snap['money_market']['active_driver'],
            'workflows': wf_snap,
            'max_workers': self.max_workers,
            'sessions_count': sess_cnt,
            'total_messages_parsed': total,
            'peak_parallel_sessions': peak,
            'database': db_snap,
            'qidian_ingest_mode': self.qidian_ingest_mode,
            'parser_router': self.parser_router.config_snapshot(),
            'active_collectors_count': len(self.parser_router.collectors_snapshot()),
            'downstream': self.pusher.stats_snapshot(),
            'mq': self.mq_publisher.stats_snapshot(),
            'es_fuzzy': {
                'driver': self.es_service.status_snapshot(preview_per_type=0)['driver'],
                'source_mode': getattr(self.es_service, 'source_mode', 'file_schedule'),
                'es_index': self.es_service.es_index,
                'sync_dir': str(self.es_service.sync_dir or ''),
                'sync_scheduler': self.es_service.status_snapshot(preview_per_type=0).get('sync_scheduler', {}),
                'counts_by_type': self.es_service.counts_by_type(),
            },
            'timestamp': utc_now_iso(),
        }


def _resolve_allowed_cors_origin(origin_hdr: str | None) -> str | None:
    """仅当请求 Origin 为本地回环（localhost / 127.0.0.1 / [::1]）或匹配环境变量 MSG_RECEIVER_CORS_ORIGIN 时回显该 Origin。"""
    origin = (origin_hdr or '').strip()
    if not origin or any(ch in origin for ch in ('\r', '\n', '\x00')):
        return None
    env_allowed = (os.environ.get('MSG_RECEIVER_CORS_ORIGIN') or '').strip()
    if env_allowed:
        whitelist = {item.strip() for item in env_allowed.split(',') if item.strip()}
        if origin in whitelist:
            return origin
    parts = urllib.parse.urlsplit(origin)
    if (
        parts.scheme.lower() in ('http', 'https')
        and (parts.hostname or '').lower() in ('localhost', '127.0.0.1', '::1')
        and not parts.path
        and not parts.query
        and not parts.fragment
        and parts.username is None
    ):
        return origin
    return None


class MsgReceiverHTTPServer(http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 256
    request_timeout = 30
    # 仅供进程内显式装配的纯内存演示使用。不能跨进程写入部署中的接收器。
    embedded_pushers = weakref.WeakValueDictionary()

    def __init__(
        self,
        server_address,
        RequestHandlerClass,
        bind_and_activate: bool = True,
        *,
        max_workers: int | None = None,
    ):
        self._http_max_workers = (
            max(4, min(512, int(max_workers)))
            if max_workers is not None
            else _env_int('RECEIVER_HTTP_WORKERS', 64, 4, 512)
        )
        # 套接字空闲超时只约束读写，不截断正在执行的工作流。
        self.request_timeout = _env_int('RECEIVER_HTTP_IDLE_TIMEOUT_SECONDS', self.request_timeout, 1, 300)
        max_ws = _env_int('RECEIVER_MAX_WS', 32, 1, 256)
        self._http_slots = threading.BoundedSemaphore(self._http_max_workers)
        self._ws_slots = threading.BoundedSemaphore(max_ws)
        self._slot_tls = threading.local()
        self._http_pool = ThreadPoolExecutor(
            max_workers=self._http_max_workers + max_ws,
            thread_name_prefix='hx-http',
        )
        self._pool_closed = False
        try:
            super().__init__(server_address, RequestHandlerClass, bind_and_activate=bind_and_activate)
        except BaseException:
            self._pool_closed = True
            self._http_pool.shutdown(wait=False)
            raise

    def transfer_to_ws(self) -> bool:
        """升级后将连接转入独立的长连接配额，归还普通请求名额。"""
        if self._slot_tls.ws:
            return True
        if not self._ws_slots.acquire(blocking=False):
            return False
        self._slot_tls.ws = True
        self._http_slots.release()
        return True

    def process_request_thread(self, request, client_address) -> None:
        self._slot_tls.ws = False
        try:
            self.finish_request(request, client_address)
        except Exception:
            self.handle_error(request, client_address)
        finally:
            try:
                self.shutdown_request(request)
            finally:
                if self._slot_tls.ws:
                    self._slot_tls.ws = False
                    self._ws_slots.release()
                else:
                    self._http_slots.release()

    def process_request(self, request, client_address) -> None:
        if not self._http_slots.acquire(blocking=False):
            try:
                request.settimeout(0.05)
                request.sendall(b'HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n'
                                b'Retry-After: 1\r\nContent-Length: 0\r\n\r\n')
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            self._http_pool.submit(self.process_request_thread, request, client_address)
        except RuntimeError:
            self._http_slots.release()
            self.shutdown_request(request)

    def server_activate(self):
        super().server_activate()
        pusher = getattr(self.RequestHandlerClass, 'embedded_pusher', None)
        if pusher is not None and self.server_address[0] == '127.0.0.1':
            self.embedded_pushers[self.server_port] = pusher

    def server_close(self):
        port = getattr(self, 'server_port', None)
        if self.embedded_pushers.get(port) is getattr(self.RequestHandlerClass, 'embedded_pusher', None):
            self.embedded_pushers.pop(port, None)
        super().server_close()
        if not getattr(self, '_pool_closed', True):
            self._pool_closed = True
            try:
                self._http_pool.shutdown(wait=False, cancel_futures=True)
            except TypeError:
                self._http_pool.shutdown(wait=False)

    def finish_request(self, request, client_address) -> None:
        request.settimeout(self.request_timeout)
        super().finish_request(request, client_address)


def make_receiver_handler(hub: SessionEngineHub, api_token: str | None = None, *,
                          live: LiveChannel | None = None, tester_private: bool = False):
    preset_catalog = build_preset_catalog()
    preset_map = build_presets()

    def public_only():
        return not tester_private and public_routes_only()

    def _replay_ready() -> bool:
        if tester_private:
            return bool(getattr(hub, 'require_tester_dify', False))
        if public_only():
            return False
        lock = getattr(hub, '_config_lock', None)
        if lock is not None:
            with lock:
                clients = getattr(hub, '_dify_clients', None) or {}
                return bool(getattr(hub, 'llm_enabled', False)) and bool(
                    clients.get('spot_bond') or clients.get('money_market')
                )
        clients = getattr(hub, '_dify_clients', None) or {}
        return bool(getattr(hub, 'llm_enabled', False)) and bool(
            clients.get('spot_bond') or clients.get('money_market')
        )

    if (tester_private or not public_only()) and callable(getattr(type(hub), 'new_replay_engine', None)):
        hub.test_replays = ReplayRegistry(hub, hub.new_replay_engine)

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = 'HuaxiaMsgReceiver/2.0'
        sys_version = ''

        def log_message(self, fmt, *args):
            return

        def send_error(self, code, message=None, explain=None):
            """标准库兜底错误（未实现的方法 PUT/PATCH/HEAD 等返回的 501、请求行错误）也统一回 JSON 并带 X-Request-ID。
            未实现的方法对外按 405 METHOD_NOT_ALLOWED 返回，与 DMZ nginx 口径一致。"""
            if getattr(self, 'headers', None) is None:
                return super().send_error(code, message, explain)
            self.close_connection = True
            try:
                if int(code) == 501:
                    code, obj = 405, {'error': 'METHOD_NOT_ALLOWED', 'retryable': False, 'request_id': self._request_id()}
                    # RFC 9110 §15.5.6：405 必须带 Allow
                    extra = {'Allow': 'POST, OPTIONS' if public_only() else 'GET, POST, DELETE, OPTIONS'}
                else:
                    try:
                        err = http.HTTPStatus(int(code)).name
                    except ValueError:
                        err = 'HTTP_ERROR'
                    code, obj, extra = int(code), {'error': err, 'retryable': False, 'request_id': self._request_id()}, None
                if getattr(self, 'command', None) == 'HEAD':
                    # RFC 9110 §9.3.2：HEAD 响应不带消息体
                    raw = json.dumps(obj, ensure_ascii=False).encode('utf-8')
                    self._hx_bytes = 0
                    self.send_response(code)
                    self.send_header('Content-Type', 'application/json; charset=utf-8')
                    self.send_header('Content-Length', str(len(raw)))
                    self.send_header('X-Request-ID', self._request_id())
                    for hk, hv in (extra or {}).items():
                        self.send_header(hk, hv)
                    self.end_headers()
                    return None
                return self._send_json(code, obj, extra_headers=extra)
            except Exception:
                return super().send_error(code, message, explain)

        def parse_request(self):
            self._hx_t0 = time.monotonic()
            self._hx_bytes = 0
            self._hx_rid = None
            return super().parse_request()

        def _request_id(self) -> str:
            """本次请求号：优先沿用 DMZ nginx 传入的 X-Request-ID（与 nginx 审计日志一致），否则生成。"""
            rid = getattr(self, '_hx_rid', None)
            if rid:
                return rid
            hdrs = getattr(self, 'headers', None)
            raw = ((hdrs.get('X-Request-ID') if hdrs is not None else '') or '').strip()
            rid = raw if _REQUEST_ID_RE.fullmatch(raw) else uuid.uuid4().hex
            self._hx_rid = rid
            return rid

        def log_request(self, code='-', size='-'):
            """访问日志（对外两个接口记 INFO，其余 DEBUG）。不记 Authorization、签名、请求体和查询串。
            各机器时钟不同步，跨 互联网 PC / DMZ / 应用 排障一律按 request_id 对齐，不按时间。"""
            try:
                hdrs = getattr(self, 'headers', None)
                path = urllib.parse.urlsplit(getattr(self, 'path', '') or '').path
                t0 = getattr(self, '_hx_t0', None)
                rec = {
                    'request_id': self._request_id(),
                    'method': getattr(self, 'command', None),
                    'path': path,
                    'status': int(code) if str(code).isdigit() else str(code),
                    'bytes_out': getattr(self, '_hx_bytes', 0),
                    'ms': round((time.monotonic() - t0) * 1000, 1) if t0 is not None else None,
                    'peer': (self.client_address or ('',))[0] if getattr(self, 'client_address', None) else None,
                    'x_real_ip': (hdrs.get('X-Real-IP') if hdrs is not None else None),
                    'x_forwarded_for': (hdrs.get('X-Forwarded-For') if hdrs is not None else None),
                    'collector_id': (hdrs.get('X-Huaxia-Collector-Id') if hdrs is not None else None),
                }
                if tester_private:
                    # 私有引擎不记录消息和会话。仅按请求号与测试台访问记录关联。
                    if path.startswith('/v1/sessions/') and path != '/v1/sessions/reset':
                        path = '/v1/sessions/history'
                    if not re.fullmatch(r'/[a-z0-9/-]{1,80}', path):
                        path = '/other'
                    if (path not in ('/v1/tester/live/events', '/healthz') or rec['status'] != 200
                            or os.getenv('MSG_TESTER_TRACE_POLLING') == '1'):
                        logging.getLogger('huaxia.msg_receiver').info(
                            '[TESTER-API] request_id=%s method=%s path=%s status=%s ms=%s',
                            rec['request_id'], rec['method'], path, rec['status'], rec['ms'])
                else:
                    level = logging.INFO if path in _PUBLIC_PATHS else logging.DEBUG
                    hub.logger.log(level, '[ACCESS] %s', json.dumps(rec, ensure_ascii=False))
            except Exception:
                pass

        def _authenticate(self, *, allow_source_token: bool = False) -> tuple[bool, str | None]:
            auth_hdr = self.headers.get('Authorization', '')
            x_key = (self.headers.get('X-API-Key') or '').strip()
            if not auth_hdr and x_key:
                auth_hdr = f'Bearer {x_key}'
            gw_src = self.headers.get('X-Huaxia-Verified-Source')

            if allow_source_token and hub.source_auth.has_dedicated_source_keys():
                ok_src, bound_src = hub.source_auth.authenticate_http_request(
                    auth_hdr,
                    gw_src,
                    allow_source_token=True,
                )
                if ok_src:
                    return True, bound_src
                if not api_token:
                    return False, None

            if api_token:
                ok_adm = hmac.compare_digest(auth_hdr.encode('utf-8'), f'Bearer {api_token}'.encode('utf-8'))
                if not ok_adm:
                    return False, None
                return True, (gw_src.strip() if gw_src else None)

            # 任一生产凭据（采集端、企点席位、QTrade、Webhook、复核回调）已配置时，管理面已退出本机免鉴权模式。
            if not hub.source_auth.has_admin_key() and self._production_auth_configured():
                return False, None
            return hub.source_auth.authenticate_http_request(
                auth_hdr,
                gw_src,
                allow_source_token=allow_source_token,
            )

        def _production_auth_configured(self) -> bool:
            """只要配置了任意一种生产凭据，就全局退出本机免鉴权模式（fail-closed）。"""
            return bool(api_token or self._integration_credentials_configured())

        def _integration_credentials_configured(self) -> bool:
            src_auth = getattr(hub, 'source_auth', None)
            if src_auth is not None and (src_auth.has_admin_key() or src_auth.has_dedicated_source_keys()):
                return True
            router = getattr(hub, 'parser_router', None)
            if router is not None and router.has_collector_credentials():
                return True
            if getattr(hub, 'upstream_webhook_secret', None):
                return True
            if any((os.environ.get(k) or '').strip() for k in (
                    'MSG_RECEIVER_POST_SECRET', 'UPSTREAM_WEBHOOK_SECRET', 'REVIEW_CALLBACK_SECRET')):
                return True
            return bool(live is not None and getattr(live, 'secrets', None))

        def _local_manual_simulation(self, authed_cid) -> bool:
            """独立演示页的本机管理请求。生产装配、带采集凭据和真实 Kafka 的接收器不适用。"""
            return bool(
                api_token and not authed_cid and not public_only() and not tester_private and not live
                and isinstance(hub, SessionEngineHub) and not hub.tester_sandbox and not hub._replay_mode
                and not hub.workflow_source and self._check_auth()
                and self.client_address[0] in ('127.0.0.1', '::1')
                and self.server.server_address[0] in ('127.0.0.1', '::1')
                and not self._integration_credentials_configured()
                and (hub.db_store is None or hub.db_store.dialect == 'sqlite')
                and not hub.mq_publisher.kafka_producer and not hub.mq_publisher.transport
            )

        def _authenticate_public(self, raw_body: bytes, *, dedicated=False) -> tuple[bool, str | None, str | None]:
            """对外多采集端鉴权：支持采集端专属密钥（COLLECTOR_API_KEYS_JSON / COLLECTOR_POST_SECRETS_JSON）
            以及全局 Bearer/X-API-Key 或 go-cqhttp X-Signature；旧企点席位密钥 QIDIAN_SOURCE_KEYS_JSON 仍仅用于 /v1/qidian/batches。
            """
            secret = (os.environ.get('MSG_RECEIVER_POST_SECRET') or '').strip() or None
            hdr_cid = (self.headers.get('X-Huaxia-Collector-Id') or '').strip() or None
            ok_pub, cid_pub, err_pub = hub.parser_router.authenticate_collector_request(
                raw_body=raw_body,
                auth_header=self.headers.get('Authorization'),
                x_api_key=self.headers.get('X-API-Key'),
                x_signature=self.headers.get('X-Signature'),
                x_huaxia_timestamp=self.headers.get('X-Huaxia-Timestamp'),
                x_huaxia_signature=self.headers.get('X-Huaxia-Signature'),
                claimed_collector_id=hdr_cid,
                global_api_token=None if dedicated else api_token,
                global_post_secret=None if dedicated else secret,
                require_auth=self._production_auth_configured(),
            )
            if (not ok_pub and not dedicated and err_pub != 'COLLECTOR_ID_MISMATCH'
                    and hub.source_auth.has_admin_key()):
                # 仅经 SourceAuthRegistry 注入的全局管理密钥与 MSG_RECEIVER_API_KEY 同等对待。
                auth_hdr = (self.headers.get('Authorization') or '').strip()
                x_key = (self.headers.get('X-API-Key') or '').strip()
                if not auth_hdr and x_key:
                    auth_hdr = f'Bearer {x_key}'
                if auth_hdr and hub.source_auth.authenticate_http_request(auth_hdr, None, allow_source_token=False)[0]:
                    return True, hdr_cid, None
            return ok_pub, cid_pub, err_pub

        def _check_auth(self) -> bool:
            ok, _ = self._authenticate(allow_source_token=False)
            return ok

        def _check_download_auth(self, qs) -> bool:
            if self._check_auth():
                return True
            query_key = (qs.get('api_key') or [''])[0]
            return bool(api_token and hmac.compare_digest(query_key.encode('utf-8'), api_token.encode('utf-8')))

        def _write_cors_headers(self) -> None:
            allowed_origin = _resolve_allowed_cors_origin(self.headers.get('Origin'))
            if allowed_origin:
                self.send_header('Access-Control-Allow-Origin', allowed_origin)
                self.send_header('Access-Control-Expose-Headers', 'X-Request-ID')
                self.send_header('Vary', 'Origin')
                self.send_header(
                    'Access-Control-Allow-Headers',
                    'Content-Type, Authorization, X-API-Key, Idempotency-Key, X-Huaxia-Timestamp, X-Huaxia-Signature, X-Huaxia-Collector-Id',
                )
                self.send_header('Access-Control-Allow-Methods', 'GET, POST, PUT, DELETE, OPTIONS')

        def _send_bytes(
            self,
            code: int,
            content_type: str,
            raw: bytes,
            extra_headers: dict[str, str] | None = None,
        ) -> None:
            self._hx_bytes = len(raw)
            self.send_response(code)
            self.send_header('Content-Type', content_type)
            self.send_header('Content-Length', str(len(raw)))
            self.send_header('X-Request-ID', self._request_id())
            self._write_cors_headers()
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.end_headers()
            self.wfile.write(raw)

        def _send_json(self, code: int, obj: dict, extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode('utf-8')
            self._send_bytes(code, 'application/json; charset=utf-8', raw, extra_headers=extra_headers)

        def _read_raw_body(self, *, allow_empty: bool = False) -> bytes | None:
            try:
                length = int(self.headers.get('Content-Length') or '0')
            except ValueError:
                self._send_json(400, {'error': 'INVALID_CONTENT_LENGTH'})
                return None
            if length < 0 or (length == 0 and not allow_empty) or length > 160 * 1024 * 1024:
                self._send_json(400, {'error': 'INVALID_CONTENT_LENGTH'})
                return None
            return self.rfile.read(length) if length > 0 else b''

        def _parse_json_bytes(self, raw_bytes: bytes) -> dict | None:
            try:
                val = json.loads(
                    raw_bytes.decode('utf-8'),
                    parse_constant=lambda _c: (_ for _ in ()).throw(ValueError('NON_STANDARD_JSON_CONSTANT')),
                )
                if not isinstance(val, dict):
                    self._send_json(422, {'error': 'JSON_OBJECT_REQUIRED'})
                    return None
                return val
            except Exception:
                self._send_json(400, {'error': 'INVALID_JSON'})
                return None

        def _read_json(self) -> dict | None:
            raw_bytes = self._read_raw_body(allow_empty=False)
            if raw_bytes is None:
                return None
            return self._parse_json_bytes(raw_bytes)

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header('X-Request-ID', self._request_id())
            self._write_cors_headers()
            self.end_headers()

        def do_DELETE(self):
            if public_only():
                return self._send_json(404, {'error': 'NOT_FOUND'})
            if not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if path.startswith('/v1/sessions/'):
                parts = [urllib.parse.unquote(p) for p in path[len('/v1/sessions/'):].split('/') if p]
                if len(parts) == 2:
                    purge = ((qs.get('purge') or ['0'])[0]) in ('1', 'true', 'yes')
                    try:
                        removed = hub.reset_session(parts[0], parts[1], purge=purge)
                    except SessionBusy:
                        return self._send_json(409, {'error': 'SESSION_BUSY'})
                    return self._send_json(200, {'reset': True, 'purged': purge, 'existed': removed, 'domain': parts[0], 'session_id': parts[1]})
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_GET(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if public_only():
                return self._send_json(404, {'error': 'NOT_FOUND'})
            if tester_private and not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            if tester_private and path in ('/v1/tester/live/state', '/v1/tester/live/events'):
                if not live:
                    return self._send_json(503, {'enabled': False, 'error': 'LIVE_NOT_CONFIGURED'})
                if path.endswith('/state'):
                    return self._send_json(200, live.inbox.state())
                try:
                    after = int(qs.get('after', ['0'])[0])
                    limit = int(qs.get('limit', ['100'])[0])
                    if qs.get('stream_id', [live.inbox.stream])[0] != live.inbox.stream:
                        after = 0
                    return self._send_json(200, live.inbox.events(after, limit))
                except ValueError:
                    return self._send_json(422, {'error': 'LIVE_CURSOR_INVALID'})
            if path in ('/healthz', '/v1/health'):
                return self._send_json(200, hub.health_snapshot())
            if path in ('/v1/templates/import.xlsx', '/v1/templates/import.csv') or path.startswith('/v1/entities/es-samples/'):
                # 下载模板与公开示例文件允许前端直接 `<a href>` 或带 token 下载
                if not self._check_download_auth(qs):
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if path == '/v1/templates/import.xlsx':
                    return self._send_bytes(
                        200,
                        'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
                        build_template_xlsx_bytes(layout=qs.get('layout', ['legacy'])[0]),
                        {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.xlsx"'},
                    )
                if path == '/v1/templates/import.csv':
                    return self._send_bytes(
                        200,
                        'text/csv; charset=utf-8',
                        build_template_csv_bytes(layout=qs.get('layout', ['legacy'])[0]),
                        {'Content-Disposition': 'attachment; filename="huaxia_chat_import_template.csv"'},
                    )
                kind = path[len('/v1/entities/es-samples/'):].strip().lower()
                sample = read_es_sample_bytes(kind)
                if sample is None:
                    return self._send_json(404, {'error': 'SAMPLE_NOT_FOUND'})
                fname, sbytes = sample
                return self._send_bytes(
                    200,
                    'text/plain; charset=utf-8',
                    sbytes,
                    {'Content-Disposition': f'attachment; filename="{fname}"'},
                )

            if path == '/v1/mq/ws':
                if not self._check_download_auth(qs):
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if not self.server.transfer_to_ws():
                    return self._send_json(503, {'error': 'WS_CAPACITY_EXCEEDED'}, {'Retry-After': '1'})
                return hub.ws_hub.serve_http_upgrade(self, qs)

            if not self._check_auth():
                return self._send_json(401, {'error': 'UNAUTHORIZED'})
            if path == '/v1/mq/messages':
                try:
                    lim = int((qs.get('limit') or ['100'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'messages': hub.mq_publisher.list_messages(
                        domain=((qs.get('domain') or [''])[0]).strip() or None,
                        topic=((qs.get('topic') or [''])[0]).strip() or None,
                        route=((qs.get('route') or [''])[0]).strip() or None,
                        session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                        status=((qs.get('status') or [''])[0]).strip() or None,
                        order_by_send_time=True,
                        limit=lim,
                        offset=off,
                    ),
                    'stats': hub.mq_publisher.stats_snapshot(),
                })
            if path == '/v1/messages/parse/status':
                try:
                    key = [(qs.get(k) or [''])[0] for k in ('domain', 'session_id', 'message_id')]
                    code, result = hub.tester_jobs.status(*key)
                except SessionBusy:
                    return self._send_json(409, {'error': 'SESSION_BUSY'})
                except ValueError as exc:
                    return self._send_json(422, {'error': str(exc)})
                except ParseStoreUnavailable:
                    return self._send_json(503, {'status': 'unknown', 'error': 'PARSE_STATUS_UNAVAILABLE'})
                return self._send_json(code, result, {'Cache-Control': 'no-store'})
            if path == '/v1/meta':
                return self._send_json(200, hub.meta_snapshot())
            if path == '/v1/db/stats':
                return self._send_json(200, hub.db_stats_snapshot())
            if path == '/v1/presets':
                dom_filter = ((qs.get('domain') or [''])[0]).strip().lower()
                items = [p for p in preset_catalog if not dom_filter or p['domain'] == dom_filter]
                return self._send_json(200, {'presets': items})
            if path == '/v1/qidian/sources':
                return self._send_json(200, hub.collector_sources_snapshot())
            if path == '/v1/collectors':
                return self._send_json(200, hub.collector_sources_snapshot())
            if path == '/v1/router/config':
                return self._send_json(200, hub.router_config_snapshot())
            if path == '/v1/workflows/config':
                headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                return self._send_json(200, hub.workflows_config_snapshot(), headers)
            if path in ('/v1/identity/config', '/v1/config/own-identity'):
                headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                return self._send_json(200, hub.own_identity_snapshot(), headers)
            if path == '/v1/entities/es-status':
                try:
                    preview = int((qs.get('preview') or ['8'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'PREVIEW_PARAM_INVALID'})
                return self._send_json(200, hub.es_service.status_snapshot(preview_per_type=max(0, min(preview, 50))))
            if path == '/v1/entities/by-pk':
                et = ((qs.get('entity_type') or [''])[0]).strip()
                pk = ((qs.get('primary_key') or [''])[0]).strip()
                if not et or not pk:
                    return self._send_json(422, {'error': 'ENTITY_TYPE_AND_PRIMARY_KEY_REQUIRED'})
                hit = hub.es_service.lookup_by_primary_key(et, pk)
                if hit is None:
                    return self._send_json(404, {'error': 'ENTITY_NOT_FOUND', 'entity_type': et, 'primary_key': pk})
                return self._send_json(200, {'entity': hit})
            if path == '/v1/sessions':
                dom_f = ((qs.get('domain') or [''])[0]).strip().lower() or None
                try:
                    lim = int((qs.get('limit') or ['200'])[0]) if 'limit' in qs else None
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {'sessions': hub.list_sessions(domain=dom_f, limit=lim, offset=off)})
            if path.startswith('/v1/sessions/'):
                parts = [urllib.parse.unquote(p) for p in path[len('/v1/sessions/'):].split('/') if p]
                if len(parts) == 5 and parts[2] == 'before':
                    domain, sid, _, cursor, epoch = parts
                    if (domain not in ('spot_bond', 'money_market')
                            or not re.fullmatch(r'[1-9][0-9]{0,14}', cursor)
                            or not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', epoch)):
                        return self._send_json(422, {'error': 'INVALID_HISTORY_CURSOR'})
                    if hub.db_store is None:
                        return self._send_json(409, {'error': 'HISTORY_NOT_STORED'})
                    page = hub.db_store.load_earlier_turns(domain, sid, '' if epoch == '-' else epoch, int(cursor))
                    if page is None:
                        return self._send_json(409, {'error': 'SESSION_HISTORY_CHANGED'})
                    return self._send_json(200, page, {'Cache-Control': 'no-store'})
                if len(parts) == 2:
                    detail = hub.get_session_detail(parts[0], parts[1])
                    if detail is None:
                        return self._send_json(404, {'error': 'SESSION_NOT_FOUND'})
                    turns = detail.get('turns') or []
                    detail['has_earlier'] = bool(
                        turns and getattr(hub, 'db_store', None) is not None and turns[0].get('turn_no', 1) > 1
                    )
                    return self._send_json(200, detail)
            if path == '/v1/messages':
                if hub.db_store is None:
                    return self._send_json(200, {'total': 0, 'limit': 50, 'offset': 0, 'items': [], 'db_enabled': False})
                try:
                    lim = int((qs.get('limit') or ['50'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                res = hub.db_store.query_messages(
                    domain=((qs.get('domain') or [''])[0]).strip() or None,
                    session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                    status=((qs.get('status') or [''])[0]).strip() or None,
                    keyword=((qs.get('q') or [''])[0]).strip() or None,
                    limit=lim,
                    offset=off,
                )
                return self._send_json(200, res)
            if path == '/v1/inquiries':
                if hub.db_store is None:
                    return self._send_json(200, {'total': 0, 'limit': 50, 'offset': 0, 'items': [], 'db_enabled': False})
                try:
                    lim = int((qs.get('limit') or ['50'])[0])
                    off = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                raw_deal = ((qs.get('is_deal') or [''])[0]).strip().lower()
                is_deal_f = None if not raw_deal else (raw_deal in ('1', 'true', 'yes'))
                res = hub.db_store.query_inquiries(
                    domain=((qs.get('domain') or [''])[0]).strip() or None,
                    session_id=((qs.get('session_id') or [''])[0]).strip() or None,
                    status=((qs.get('status') or [''])[0]).strip() or None,
                    bond_code=((qs.get('bond_code') or [''])[0]).strip() or None,
                    is_deal=is_deal_f,
                    limit=lim,
                    offset=off,
                )
                return self._send_json(200, res)
            if path.startswith('/v1/inquiries/') and path.endswith('/revisions'):
                middle = path[len('/v1/inquiries/') : -len('/revisions')].strip('/')
                parts = [urllib.parse.unquote(p) for p in middle.split('/') if p]
                if len(parts) == 3:
                    if hub.db_store is None:
                        return self._send_json(200, {'revisions': []})
                    revs = hub.db_store.get_inquiry_revisions(parts[0], parts[1], parts[2])
                    return self._send_json(200, {'revisions': revs})
            if path == '/v1/mq/outbox':
                dom_f = ((qs.get('domain') or [''])[0]).strip() or None
                top_f = ((qs.get('topic') or [''])[0]).strip() or None
                sid_f = ((qs.get('session_id') or [''])[0]).strip() or None
                st_f = ((qs.get('status') or [''])[0]).strip() or None
                try:
                    limit = int((qs.get('limit') or ['100'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'items': hub.mq_publisher.list_staged(
                        domain=dom_f,
                        topic=top_f,
                        session_id=sid_f,
                        status=st_f,
                        limit=limit,
                    ) if hub.mq_publisher is not None else [],
                    'stats': hub.mq_publisher.stats_snapshot() if hub.mq_publisher is not None else {},
                })
            if path == '/v1/deliveries':
                route = (qs.get('route') or [None])[0]
                sid = (qs.get('session_id') or [None])[0]
                dom_f = ((qs.get('domain') or [''])[0]).strip() or None
                st_f = ((qs.get('status') or [''])[0]).strip() or None
                try:
                    limit = int((qs.get('limit') or ['100'])[0])
                    offset = int((qs.get('offset') or ['0'])[0])
                except ValueError:
                    return self._send_json(422, {'error': 'LIMIT_PARAM_INVALID'})
                return self._send_json(200, {
                    'deliveries': hub.pusher.list_deliveries(
                        route=route,
                        session_id=sid,
                        limit=limit,
                        domain=dom_f,
                        status=st_f,
                        offset=offset,
                    ),
                    'stats': hub.pusher.stats_snapshot(),
                })
            return self._send_json(404, {'error': 'NOT_FOUND'})

        def do_POST(self):
            parsed = urllib.parse.urlsplit(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)
            if public_only() and path not in _PUBLIC_PATHS:
                return self._send_json(404, {'error': 'NOT_FOUND'})
            if tester_private:
                if not self._check_auth():
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if path == '/v1/tester/replay' and getattr(hub, 'test_replays', None):
                    body = self._read_json()
                    if body is not None:
                        return self._send_json(*hub.test_replays.handle(body))
                    return
                if path in ('/v1/tester/live/mode', '/v1/tester/live/resolve'):
                    if not live:
                        return self._send_json(503, {'error': 'LIVE_NOT_CONFIGURED'})
                    body = self._read_json()
                    if body is not None:
                        fn = live.resolve if path.endswith('/resolve') else live.inbox.switch
                        return self._send_json(*fn(body))
                    return
                if path not in (
                    '/v1/messages/parse', '/v1/sessions/reset', '/v1/sessions/batch-parse',
                    '/v1/workflows/config', '/v1/workflows/probe',
                    '/v1/identity/config', '/v1/config/own-identity',
                    '/v1/entities/fuzzy-match',
                    '/v1/entities/es-sync', '/v1/entities/es-sync-upload', '/v1/entities/db-probe',
                    '/v1/entities/es-config',
                ):
                    return self._send_json(404, {'error': 'NOT_FOUND'})

            # 0. 异步复核结果回写接口（POST /v1/internal/review-flags，支持 HMAC 签名或管理员 Bearer Token）
            if path == '/v1/internal/review-flags':
                raw_rf = self._read_raw_body(allow_empty=False)
                if raw_rf is None:
                    return
                cb_secret = (os.environ.get('REVIEW_CALLBACK_SECRET') or '').strip()
                authed_rf = False
                if cb_secret:
                    ts_h = (self.headers.get('X-Huaxia-Timestamp') or '').strip()
                    sig_h = (self.headers.get('X-Huaxia-Signature') or '').strip().lower()
                    if ts_h and sig_h:
                        # 兼容旧复核回调的裸摘要，与采集端执行相同的有效期检查。
                        if not sig_h.startswith('sha256='):
                            sig_h = 'sha256=' + sig_h
                        authed_rf, _ = verify_webhook_signature(cb_secret, raw_rf, ts_h, sig_h)
                elif self._check_auth():
                    authed_rf = True
                if not authed_rf:
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                body_rf = self._parse_json_bytes(raw_rf)
                if body_rf is None:
                    return
                ok_upd = False
                dom_rf = str(body_rf.get('domain') or 'spot_bond')
                sid_rf = str(body_rf.get('session_id') or '')
                ep_rf = str(body_rf.get('session_epoch') or '')
                mid_rf = str(body_rf.get('message_id') or '')
                flags_rf = [f for f in (body_rf.get('flags') or []) if isinstance(f, dict)]
                st_rf = str(body_rf.get('status') or 'done')
                if hub.db_store is not None and sid_rf and mid_rf:
                    ok_upd = hub.db_store.update_review_flags(
                        domain=dom_rf,
                        session_id=sid_rf,
                        session_epoch=ep_rf,
                        message_id=mid_rf,
                        flags=flags_rf,
                        status=st_rf,
                    )
                with hub._hold_existing_session_ref(dom_rf, sid_rf) as mem_sess:
                    if mem_sess is not None:
                        with mem_sess['lock']:
                            replace_rf = bool(body_rf.get('replace')) or (not flags_rf and st_rf in ('cleared', 'clean', 'resolved'))
                            for tr in mem_sess.get('turns') or []:
                                if (tr.get('message') or {}).get('message_id') == mid_rf:
                                    base_flags = [] if replace_rf else list(tr.get('risk_flags') or [])
                                    merged_flags: OrderedDict[tuple[str, str, str, str], dict] = OrderedDict()
                                    for item in [*base_flags, *flags_rf]:
                                        if not isinstance(item, dict):
                                            continue
                                        sig = (
                                            str(item.get('source') or 'F-D'),
                                            str(item.get('code') or ''),
                                            str(item.get('field') or ''),
                                            str(item.get('target_ref') or ''),
                                        )
                                        merged_flags[sig] = item
                                    final_flags = list(merged_flags.values())
                                    apply_turn_review(tr, final_flags, st_rf)
                                    ok_upd = True
                return self._send_json(200 if ok_upd else 404, {'updated': ok_upd, 'message_id': mid_rf})

            # 1. 上游通用 Webhook 接入（允许使用 HMAC 签名鉴权或 Bearer Token）
            if path == '/v1/integrations/webhook/messages':
                if not hub.upstream_webhook_secret and not self._check_auth():
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                raw_wh = self._read_raw_body(allow_empty=False)
                if raw_wh is None:
                    return
                body_wh = self._parse_json_bytes(raw_wh)
                if body_wh is None:
                    return
                mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
                try:
                    w_code, w_obj = hub.receive_webhook_messages(
                        body_wh,
                        raw_bytes=raw_wh,
                        timestamp_hdr=self.headers.get('X-Huaxia-Timestamp'),
                        signature_hdr=self.headers.get('X-Huaxia-Signature'),
                        ingest_mode=mode_q or str(body_wh.get('ingest_mode') or 'sync'),
                    )
                    return self._send_json(w_code, w_obj)
                except (ValueError, FileNotFoundError) as ve:
                    return self._send_json(422, {'error': str(ve)})
                except Exception as exc:
                    hub.logger.exception('[ERROR] unhandled exception on %s', path)
                    return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})

            # 2. 对外多采集端接口：外部 IM 采集端的单条消息事件、对话附件转存（支持采集端独立密钥/签名或全局密钥）
            if path in _PUBLIC_PATHS:
                raw_pub = self._read_raw_body(allow_empty=False)
                if raw_pub is None:
                    return
                try:
                    app_id = live.qtrade_source(self.headers, raw_pub, self.path) if (
                        live and path == '/v1/messages') else ''
                except PermissionError:
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                if app_id:
                    ok_pub, authed_cid, pub_err = True, app_id, None
                else:
                    ok_pub, authed_cid, pub_err = self._authenticate_public(raw_pub)
                if not ok_pub:
                    err_code = 403 if pub_err == 'COLLECTOR_ID_MISMATCH' else 401
                    return self._send_json(err_code, {'error': pub_err or 'UNAUTHORIZED'})
                try:
                    if live and authed_cid in live.collectors and not app_id:
                        # 专用联测席位不接受仅凭全局令牌或报文字段指定身份。
                        bound = self._authenticate_public(raw_pub, dedicated=True)
                        if not hub.parser_router.has_collector_credentials() or not bound[0] or bound[1] != authed_cid:
                            raise PermissionError('LIVE_COLLECTOR_AUTH_REQUIRED')
                    if path == '/v1/files':
                        hdr_dict = {k: v for k, v in self.headers.items()}
                        if live and authed_cid in live.collectors:
                            return self._send_json(200, live.receive_file(
                                authed_cid, self.headers.get('Content-Type') or '', raw_pub, qs, hdr_dict))
                        return self._send_json(
                            200,
                            hub.receive_im_file(self.headers.get('Content-Type') or '', raw_pub, qs, headers=hdr_dict),
                        )
                    body_pub = self._parse_json_bytes(raw_pub)
                    if body_pub is None:
                        return
                    if live and live.belongs(authed_cid, body_pub):
                        parse_live = qs.get('parse', ['1'])[0].strip().lower() not in ('0', 'false', 'no')
                        return self._send_json(*live.receive(authed_cid, body_pub, parse=parse_live))
                    raw_pt = body_pub.get('post_type')
                    if raw_pt is None or not isinstance(raw_pt, str) or not raw_pt.strip():
                        return self._send_json(422, {'error': 'POST_TYPE_REQUIRED'})
                    pt = raw_pt.strip()
                    if pt in ('meta_event', 'notice', 'request'):
                        return self._send_json(200, {'accepted': True, 'ignored': True, 'post_type': pt})
                    if pt not in ('message', 'message_sent'):
                        return self._send_json(422, {'error': 'POST_TYPE_INVALID'})
                    if body_pub.get('message_seq') is None:
                        parse_q = ((qs.get('parse') or ['1'])[0]).strip().lower() not in ('0', 'false', 'no')
                        m_code, m_obj = hub.receive_collector_raw_message(
                            body_pub,
                            authed_source_id=authed_cid,
                            parse=parse_q,
                            manual_simulation=qs.get('parse') == ['1'] and self._local_manual_simulation(authed_cid),
                        )
                        return self._send_json(m_code, m_obj)
                    return self._send_json(
                        200,
                        hub.receive_im_event(
                            body_pub,
                            authed_collector_id=authed_cid,
                            header_collector_id=self.headers.get('X-Huaxia-Collector-Id'),
                        ),
                    )
                except PermissionError as pe:
                    return self._send_json(403, {'error': str(pe)})
                except FileUploadError as fe:
                    return self._send_json(fe.status, fe.payload if fe.payload is not None else {'error': str(fe)})
                except ImAttachmentRollbackError as rbe:
                    return self._send_json(rbe.status, rbe.payload)
                except MessageIdConflictError:
                    return self._send_json(409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'})
                except StorageConflictError:
                    return self._send_json(503, {'error': 'INGRESS_BUSY', 'retryable': True})
                except ValueError as ve:
                    return self._send_json(422, {'error': str(ve)})
                except Exception:
                    # 对外接口经互联网暴露：不回显异常原文（可能含库地址/路径），详情只写日志，凭 request_id 关联
                    rid = self._request_id()
                    hub.logger.exception('[ERROR] unhandled exception on %s request_id=%s', path, rid)
                    return self._send_json(500, {'error': 'INTERNAL_ERROR', 'retryable': True, 'request_id': rid})

            # 2b. 统一多采集端并发上报网关 POST /v1/collectors/messages（同时支持各采集端专属 API Key/签名或管理员 Token）
            if path == '/v1/collectors/messages':
                raw_cm = self._read_raw_body(allow_empty=False)
                if raw_cm is None:
                    return
                ok_cm, authed_cid, cm_err = self._authenticate_public(raw_cm)
                if not ok_cm:
                    if self._check_auth():
                        ok_cm, authed_cid, cm_err = True, None, None
                    else:
                        err_code = 403 if cm_err == 'COLLECTOR_ID_MISMATCH' else 401
                        return self._send_json(err_code, {'error': cm_err or 'UNAUTHORIZED'})
                body_cm = self._parse_json_bytes(raw_cm)
                if body_cm is None:
                    return
                mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
                try:
                    c_code, c_obj = hub.receive_collector_messages(
                        body_cm,
                        authed_collector_id=authed_cid,
                        header_collector_id=self.headers.get('X-Huaxia-Collector-Id'),
                        ingest_mode=mode_q or str(body_cm.get('ingest_mode') or 'sync'),
                    )
                    return self._send_json(c_code, c_obj)
                except PermissionError as pe:
                    return self._send_json(403, {'error': str(pe)})
                except ImAttachmentRollbackError as rbe:
                    return self._send_json(rbe.status, rbe.payload)
                except MessageIdConflictError:
                    return self._send_json(409, {'error': 'MESSAGE_ID_CONTENT_CONFLICT'})
                except ValueError as ve:
                    return self._send_json(422, {'error': str(ve)})
                except Exception as exc:
                    hub.logger.exception('[ERROR] unhandled exception on %s', path)
                    return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})

            # 3. 企点批次与实体模糊匹配支持多席位专属密钥鉴权（内部路由）
            allow_src_tok = path in ('/v1/qidian/batches', '/v1/entities/fuzzy-match', '/v1/es/fuzzy-match')
            authed, bound_source = self._authenticate(allow_source_token=allow_src_tok)
            if not authed:
                return self._send_json(401, {'error': 'UNAUTHORIZED'})

            if not public_only() and path == '/v1/tester/replay' and getattr(hub, 'test_replays', None):
                if not self._check_auth():
                    return self._send_json(401, {'error': 'UNAUTHORIZED'})
                body = self._read_json()
                if body is not None:
                    return self._send_json(*hub.test_replays.handle(body))
                return

            if path == '/v1/mq/drain' or (path.startswith('/v1/mq/messages/') and path.endswith('/retry')):
                raw_mq_opt = self._read_raw_body(allow_empty=True)
                if raw_mq_opt is None:
                    return
                body_mq_opt = self._parse_json_bytes(raw_mq_opt) if raw_mq_opt else {}
                if body_mq_opt is None:
                    return
                if path == '/v1/mq/drain':
                    return self._send_json(200, hub.mq_publisher.drain(max_items=int(body_mq_opt.get('max_items') or 100)))
                mq_id = urllib.parse.unquote(path[len('/v1/mq/messages/') : -len('/retry')].strip('/'))
                confirm_unknown = bool(body_mq_opt.get('confirm_unknown'))
                retried_mq = hub.mq_publisher.retry_by_id(mq_id, confirm_unknown=confirm_unknown)
                if retried_mq is None:
                    return self._send_json(404, {'error': 'MQ_MESSAGE_NOT_FOUND'})
                if retried_mq.get('status') == 'outcome_unknown' and not confirm_unknown:
                    return self._send_json(
                        409,
                        {
                            'retried': False,
                            'status': 'outcome_unknown',
                            'error': 'OUTCOME_UNKNOWN_CONFIRM_REQUIRED',
                            'mq_message': retried_mq,
                        },
                    )
                return self._send_json(200, {'retried': True, 'mq_message': retried_mq})

            if path == '/v1/entities/es-sync-upload':
                raw_bin = self._read_raw_body(allow_empty=False)
                if raw_bin is None:
                    return
                fname = (qs.get('filename') or ['upload.zip'])[0]
                replace_t = ((qs.get('replace_type') or ['1'])[0]) != '0'
                push_rem = ((qs.get('push_remote') or ['1'])[0]) != '0'
                ok_pres = ((qs.get('ok_present') or ['0'])[0]) == '1'
                is_zip = fname.lower().endswith('.zip') or raw_bin[:4] == b'PK\x03\x04'
                upload_item: dict = {'filename': fname, 'content': raw_bin}
                if not is_zip:
                    upload_item['ok_file_present'] = ok_pres
                enforce_ok = True if hub.es_service.require_ok_file else None
                try:
                    sync_res = hub.es_service.sync_files_payload(
                        [upload_item],
                        replace_type=replace_t,
                        push_remote=push_rem,
                        enforce_ok_file=enforce_ok,
                    )
                    return self._send_json(200, sync_res)
                except (ValueError, FileNotFoundError) as ve:
                    return self._send_json(422, {'error': str(ve)})
                except Exception as exc:
                    hub.logger.exception('[ERROR] unhandled exception on %s', path)
                    return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})

            if path in ('/v1/imports/parse-file', '/v1/imports/batch-file'):
                raw_file = self._read_raw_body(allow_empty=False)
                if raw_file is None:
                    return
                fname = (qs.get('filename') or [''])[0]
                try:
                    dom = ((qs.get('domain') or ['spot_bond'])[0]).strip() or 'spot_bond'
                    msgs = decode_uploaded_messages(fname, raw_file, domain=dom, identity_profile=hub._own_identity_profile)
                    if path == '/v1/imports/parse-file':
                        return self._send_json(200, {'messages': msgs, 'count': len(msgs)})
                    reset_before = ((qs.get('reset') or ['1'])[0]) == '1'
                    out = hub.parse_batch(msgs, default_domain=dom, reset_before=reset_before)
                    return self._send_json(200, out)
                except ValueError as ve:
                    return self._send_json(422, {'error': str(ve)})
                except Exception as exc:
                    hub.logger.exception('[ERROR] unhandled exception on %s', path)
                    return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})

            if path in ('/v1/deliveries/drain', '/v1/qidian/drain') or (
                path.startswith('/v1/deliveries/') and path.endswith('/retry')
            ):
                raw_opt = self._read_raw_body(allow_empty=True)
                if raw_opt is None:
                    return
                body_opt = self._parse_json_bytes(raw_opt) if raw_opt else {}
                if body_opt is None:
                    return
                try:
                    if path == '/v1/deliveries/drain':
                        cnt = hub._bg_coordinator.drain_deliver(max_items=int(body_opt.get('max_items') or 100))
                        return self._send_json(200, {'drained': cnt, 'stats': hub.pusher.stats_snapshot()})
                    if path == '/v1/qidian/drain':
                        res_d = hub.drain_async_queues(max_items=int(body_opt.get('max_items') or 200))
                        return self._send_json(200, res_d)
                    did = urllib.parse.unquote(path[len('/v1/deliveries/') : -len('/retry')].strip('/'))
                    retried = hub.pusher.retry_delivery_by_id(did)
                    if retried is None:
                        return self._send_json(404, {'error': 'DELIVERY_NOT_FOUND'})
                    return self._send_json(200, {'retried': True, 'delivery': retried})
                except ValueError as ve:
                    return self._send_json(422, {'error': str(ve)})

            body = self._read_json()
            if body is None:
                return
            try:
                if path == '/v1/qidian/batches':
                    mode_q = ((qs.get('mode') or [''])[0]).strip().lower() or None
                    q_code, q_obj, q_hdrs = hub.receive_qidian_batch(
                        body,
                        authed_source_id=bound_source,
                        ingest_mode=mode_q,
                    )
                    return self._send_json(q_code, q_obj, extra_headers=q_hdrs)
                if path == '/v1/qidian/sources/routing':
                    return self._send_json(200, hub.update_source_routing(body))
                if path == '/v1/router/config':
                    return self._send_json(200, hub.update_router_config(body))
                if path == '/v1/router/decide':
                    dec = hub.decide_parser_route(
                        explicit_parser=body.get('target_parser') or body.get('parser'),
                        explicit_domain=body.get('domain'),
                        collector_id=body.get('collector_id'),
                        source_id=body.get('source_id'),
                        account_id=body.get('account_id') or body.get('self_id'),
                        our_party=body.get('our_party'),
                        session_id=body.get('session_id'),
                        conversation_id=body.get('conversation_id'),
                        group_id=body.get('group_id'),
                        group_name=body.get('group_name'),
                        peer_id=body.get('peer_id'),
                        peer_name=body.get('peer_name') or body.get('counterparty'),
                        raw_text=body.get('raw_text') or body.get('content'),
                        fallback_domain=body.get('fallback_domain'),
                    )
                    return self._send_json(200, dec.to_dict())
                if path in ('/v1/imports/parse-text', '/v1/imports/batch-text'):
                    msgs = parse_four_column_text(body.get('text') or '', domain=body.get('domain') or 'spot_bond',
                                                  identity_profile=hub._own_identity_profile)
                    if path == '/v1/imports/parse-text':
                        return self._send_json(200, {'messages': msgs, 'count': len(msgs)})
                    out = hub.parse_batch(
                        msgs,
                        default_domain=str(body.get('domain') or 'spot_bond'),
                        reset_before=bool(body.get('reset_before', True)),
                    )
                    return self._send_json(200, out)
                if path == '/v1/presets/run':
                    pid = str(body.get('preset_id') or '')
                    if pid not in preset_map:
                        return self._send_json(404, {'error': f'UNKNOWN_PRESET:{pid}'})
                    dom, msgs = preset_map[pid]
                    out = hub.parse_batch(msgs, default_domain=dom, reset_before=True)
                    return self._send_json(200, {'domain': dom, 'preset_id': pid, 'batch': out})
                if path == '/v1/messages/parse':
                    asynchronous = qs.get('async') == ['1']
                    if asynchronous or (body.get('domain') in ('spot_bond', 'money_market')
                                        and body.get('session_id') and body.get('message_id')):
                        code, result = hub.tester_jobs.submit(body, wait=not asynchronous)
                        return self._send_json(code, result)
                    out = hub.parse_message(body)
                    return self._send_json(200, out)
                if path == '/v1/sessions/batch-parse':
                    out = hub.parse_batch(
                        body.get('messages') or [],
                        default_domain=str(body.get('domain') or 'spot_bond'),
                        default_session_id=body.get('session_id'),
                        reset_before=bool(body.get('reset_before', False)),
                    )
                    return self._send_json(200, out)
                if path == '/v1/sessions/reset':
                    dom = str(body.get('domain') or 'spot_bond')
                    sid = str(body.get('session_id') or '')
                    purge = bool(body.get('purge', False))
                    removed = hub.reset_session(dom, sid, purge=purge)
                    return self._send_json(200, {'reset': True, 'purged': purge, 'existed': removed, 'domain': dom, 'session_id': sid})
                if path == '/v1/downstream/config':
                    urls = hub.pusher.update_endpoints(
                        inquiry_url=body.get('inquiry_url'),
                        deal_url=body.get('deal_url'),
                        batch_quote_url=body.get('batch_quote_url'),
                        money_result_url=body.get('money_result_url'),
                    )
                    if hub.db_store is not None:
                        hub.db_store.save_config('downstream_endpoints', urls)
                    return self._send_json(200, {'updated': True, 'endpoints': urls})
                if path == '/v1/workflows/config':
                    snap = hub.update_workflows_config(body)
                    headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                    return self._send_json(200, {'updated': True, **snap}, headers)
                if path in ('/v1/identity/config', '/v1/config/own-identity'):
                    snap = hub.update_own_identity(body)
                    headers = {'X-Huaxia-Tester-Replay': '1'} if _replay_ready() else None
                    return self._send_json(200, {'updated': True, **snap}, headers)
                if path == '/v1/workflows/probe':
                    probe_res = hub.probe_workflow(body)
                    return self._send_json(200, probe_res)
                if path in ('/v1/entities/fuzzy-match', '/v1/es/fuzzy-match'):
                    try:
                        service = hub.business_es_service if tester_private and body.get('business_lookup') is True else hub.es_service
                        if hasattr(service, 'fuzzy_match_cached'):
                            match_res = service.fuzzy_match_cached(body, respect_circuit_breaker=True)
                        else:
                            match_res = service.fuzzy_match(body)
                    except Exception as exc:
                        code, data = match_error_response(exc, request_id=self._request_id())
                        if code >= 500:
                            log_fuzzy_error(hub.logger, exc, data)
                        return self._send_json(code, data)
                    return self._send_json(200, match_res)
                if path == '/v1/entities/es-sync':
                    req_ok = (
                        bool(body['require_ok_file'])
                        if 'require_ok_file' in body and body['require_ok_file'] is not None
                        else hub.es_service.require_ok_file
                    )
                    if isinstance(body.get('files'), list) and body['files']:
                        sync_res = hub.es_service.sync_files_payload(
                            body['files'],
                            replace_type=bool(body.get('replace_type', True)),
                            push_remote=bool(body.get('push_remote', True)),
                            enforce_ok_file=True if req_ok else None,
                        )
                    elif body.get('mode') == 'database' or (
                        body.get('mode') is None
                        and not body.get('sync_dir')
                        and hub.es_service.source_mode in ('db_schedule', 'db_direct')
                    ):
                        sync_res = hub.es_service.sync_from_database(
                            push_remote=bool(body.get('push_remote', True)),
                            force_refresh=True,
                        )
                    elif body.get('mode') == 'samples':
                        sample_dir = ROOT / 'datasets' / 'es_sync_samples'
                        sync_res = hub.es_service.sync_from_directory(sample_dir, push_remote=bool(body.get('push_remote', True)))
                    elif body.get('mode') == 'benchmark':
                        bench_dir = ROOT / 'datasets' / 'public_financial_fuzzy_benchmark'
                        sync_res = hub.es_service.sync_from_directory(bench_dir, push_remote=bool(body.get('push_remote', True)))
                    else:
                        raw_sdir_in = body.get('sync_dir')
                        if raw_sdir_in is not None and str(raw_sdir_in) != '':
                            if any(ch in str(raw_sdir_in) for ch in ('\x00', '\r', '\n')):
                                raise ValueError('ES_SYNC_DIR_FORBIDDEN')
                            raw_sdir = str(raw_sdir_in).strip()
                            sdir = validate_es_sync_dir(raw_sdir, base_root=ROOT) if raw_sdir else None
                        else:
                            sdir = None
                        sdate = (body.get('sync_date') or '').strip() or None
                        sync_res = hub.es_service.sync_from_directory(
                            sdir,
                            target_date=sdate,
                            push_remote=bool(body.get('push_remote', True)),
                            require_ok_file=req_ok,
                        )
                    return self._send_json(200, sync_res)
                if path == '/v1/entities/db-probe':
                    config = body.get('master_db')
                    if config is not None and not isinstance(config, dict):
                        return self._send_json(422, {'error': 'MASTER_DB_CONFIG_INVALID'})
                    tmp_db = hub.es_service.db_source.copy_for_probe(config)
                    try:
                        probe_res = tmp_db.probe_connection()
                    except Exception as exc:
                        hub.logger.warning('[DB] master data probe failed: %s', type(exc).__name__)
                        return self._send_json(422, {'error': 'MASTER_DB_PROBE_FAILED'})
                    return self._send_json(200, probe_res)
                if path == '/v1/entities/es-config':
                    raw_cfg_dir = body.get('sync_dir')
                    resolved_cfg_dir: Path | str | None = None
                    if raw_cfg_dir is not None:
                        s_raw = str(raw_cfg_dir)
                        if any(ch in s_raw for ch in ('\x00', '\r', '\n')):
                            raise ValueError('ES_SYNC_DIR_FORBIDDEN')
                        s_cfg = s_raw.strip()
                        resolved_cfg_dir = validate_es_sync_dir(s_cfg, base_root=ROOT) if s_cfg else ''
                    snap = hub.es_service.update_config(
                        es_base_url=body.get('es_base_url'),
                        es_index=body.get('es_index'),
                        es_api_key=body.get('es_api_key'),
                        sync_dir=resolved_cfg_dir,
                        sync_schedule=body.get('sync_schedule'),
                        require_ok_file=body.get('require_ok_file'),
                        source_mode=body.get('source_mode'),
                        master_db=body.get('master_db') if isinstance(body.get('master_db'), dict) else None,
                    )
                    if body.get('source_mode') is not None and hasattr(hub, 'refresh_business_es'):
                        # 管理台切到 db_direct 等来源后，解析主链的业务只读源同步切换。
                        hub.refresh_business_es()
                    if hub.db_store is not None and (body.get('source_mode') is not None or isinstance(body.get('master_db'), dict)):
                        saved_db_cfg = hub.es_service.db_source.public_config_snapshot()
                        saved_db_cfg.pop('password_masked', None)
                        saved_db_cfg.pop('password_configured', None)
                        saved_db_cfg.pop('configured', None)
                        hub.db_store.save_config('master_data_fuzzy_config', {
                            'source_mode': hub.es_service.source_mode,
                            'master_db': saved_db_cfg,
                        })
                    if body.get('persist_env') and hub.env_file_path:
                        raw_dir_to_save = str(raw_cfg_dir).strip() if raw_cfg_dir is not None else str(hub.es_service.sync_dir or '')
                        env_updates = {
                            'MASTER_DATA_SOURCE_MODE': hub.es_service.source_mode,
                            'MASTER_DB_DIALECT': hub.es_service.db_source.dialect,
                            'MASTER_DB_HOST': hub.es_service.db_source.host,
                            'MASTER_DB_PORT': str(hub.es_service.db_source.port),
                            'MASTER_DB_DATABASE': hub.es_service.db_source.database,
                            'MASTER_DB_SERVICE_NAME': hub.es_service.db_source.service_name,
                            'MASTER_DB_SID': hub.es_service.db_source.sid,
                            'MASTER_DB_USER': hub.es_service.db_source.user,
                            'MASTER_DB_INCLUDE_INACTIVE': 'true' if hub.es_service.db_source.include_inactive else 'false',
                            'MASTER_DB_CACHE_TTL_SECONDS': str(hub.es_service.db_source.cache_ttl_seconds),
                            'MASTER_DB_TABLES_JSON': json.dumps(hub.es_service.db_source.table_mappings, ensure_ascii=False),
                            'ES_SYNC_DIR': raw_dir_to_save,
                            'ES_SYNC_SCHEDULE': snap.get('sync_scheduler', {}).get('schedule_raw', ''),
                            'ES_SYNC_REQUIRE_OK': 'true' if hub.es_service.require_ok_file else 'false',
                            'ES_BASE_URL': hub.es_service.es_base_url,
                            'ES_INDEX': hub.es_service.es_index,
                            'ES_API_KEY': hub.es_service.es_api_key,
                        }
                        env_updates['MASTER_DB_PASSWORD'] = hub.es_service.db_source.password
                        env_updates['MASTER_DB_SQLITE_PATH'] = hub.es_service.db_source.sqlite_path
                        persist_env_updates(hub.env_file_path, env_updates)
                    return self._send_json(200, {'updated': True, **snap})
            except SessionBusy:
                return self._send_json(409, {'error': 'SESSION_BUSY'})
            except ParseStoreUnavailable:
                return self._send_json(503, {'status': 'unknown', 'error': 'PARSE_STATUS_UNAVAILABLE'})
            except (ValueError, FileNotFoundError) as ve:
                return self._send_json(422, {'error': str(ve)})
            except Exception as exc:
                hub.logger.exception('[ERROR] unhandled exception on %s', path)
                return self._send_json(500, {'error': f'{type(exc).__name__}:{exc}'})
            return self._send_json(404, {'error': 'NOT_FOUND'})

    if (not public_only() and not tester_private and not api_token and isinstance(hub, SessionEngineHub)
            and hub.db_store is None
            and hub.pusher.db_store is None):
        Handler.embedded_pusher = hub.pusher
    return Handler


def build_hub_from_env(logger: logging.Logger, env_file_path: Path | None = None, *, start_background_tasks: bool = True) -> SessionEngineHub:
    for env_dsl_key in ('DIFY_SPOT_BOND_DSL_PATH', 'DIFY_MONEY_DSL_PATH'):
        raw_env_dsl = (os.environ.get(env_dsl_key) or '').strip()
        if raw_env_dsl and not any(ch in raw_env_dsl for ch in ('\x00', '\r', '\n')):
            p_dsl = Path(raw_env_dsl)
            res_dsl = (p_dsl if p_dsl.is_absolute() else (ROOT / p_dsl)).resolve()
            if not _is_forbidden_sensitive_path(p_dsl, res_dsl, raw_is_abs=p_dsl.is_absolute()):
                _INITIAL_ENV_DSL_DIRS.add(res_dsl.parent)
    raw_data_dir = os.environ.get('MSG_RECEIVER_DATA_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime'))
    data_dir = Path(raw_data_dir) if Path(raw_data_dir).is_absolute() else (ROOT / raw_data_dir)
    db_store = build_relational_store_from_env(default_data_dir=data_dir)
    if db_store is not None:
        try:
            db_store.check_schema()
        except Exception:
            db_store.close()
            raise
    source_auth = SourceAuthRegistry.from_env()
    pusher = ThreeRouteDownstreamPusher(
        inquiry_url=os.environ.get('DOWNSTREAM_INQUIRY_URL'),
        deal_url=os.environ.get('DOWNSTREAM_DEAL_URL'),
        batch_quote_url=os.environ.get('DOWNSTREAM_BATCH_QUOTE_URL'),
        money_result_url=os.environ.get('DOWNSTREAM_MONEY_URL'),
        api_key=os.environ.get('DOWNSTREAM_API_KEY', 'huaxia-downstream-token'),
        signing_secret=os.environ.get('DOWNSTREAM_SIGNING_SECRET'),
        timeout=int(os.environ.get('DOWNSTREAM_TIMEOUT_SECONDS', '10')),
        max_attempts=int(os.environ.get('OUTBOX_MAX_ATTEMPTS', '8')),
        retry_base_ms=int(os.environ.get('OUTBOX_RETRY_BASE_MS', '1500')),
        ca_file=os.environ.get('HTTP_CA_FILE'),
        db_store=db_store,
        logger=logger,
    )
    raw_es_sync = (os.environ.get('ES_SYNC_DIR') or os.environ.get('SYNC_DATA_DIR') or '').strip()
    if raw_es_sync:
        es_sync_dir = Path(raw_es_sync) if Path(raw_es_sync).is_absolute() else (ROOT / raw_es_sync)
    else:
        es_sync_dir = ROOT / 'datasets' / 'es_sync_samples'
    es_require_ok = (os.environ.get('ES_SYNC_REQUIRE_OK') or '').strip().lower() in ('1', 'true', 'yes')
    es_sync_schedule = (os.environ.get('ES_SYNC_SCHEDULE') or '').strip()
    es_preserve_raw = os.environ.get('ES_PRESERVE_EXISTING')
    es_preserve_existing = _parse_bool_flag(es_preserve_raw, True) if es_preserve_raw is not None else True
    es_kwargs: dict = {
        'es_base_url': os.environ.get('ES_BASE_URL'),
        'es_index': os.environ.get('ES_INDEX', 'huaxia_entity_master'),
        'es_api_key': os.environ.get('ES_API_KEY'),
        'es_timeout': int(os.environ.get('ES_TIMEOUT_SECONDS', '10')),
        'sync_dir': es_sync_dir,
        'sync_schedule': es_sync_schedule,
        'require_ok_file': es_require_ok,
        'auto_start_scheduler': start_background_tasks,
        'storage_path': data_dir / 'es_local_index.json',
        'ca_file': os.environ.get('HTTP_CA_FILE'),
        'index_schema_path': _resolve_entity_index_schema_path(),
    }
    es_init_params = inspect.signature(EsFuzzyService.__init__).parameters
    if 'preserve_existing' in es_init_params:
        es_kwargs['preserve_existing'] = es_preserve_existing
    if 'source_mode' in es_init_params:
        es_kwargs['source_mode'] = os.environ.get('MASTER_DATA_SOURCE_MODE', 'file_schedule')
    if 'db_source' in es_init_params:
        es_kwargs['db_source'] = MasterDataDbSource.from_env()
    es_srv = EsFuzzyService(**es_kwargs)
    global_mode = os.environ.get('ENGINE_MODE', 'auto').strip().lower()
    return SessionEngineHub(
        production_identity_defaults=True,
        engine_mode=global_mode,
        spot_mode=os.environ.get('DIFY_SPOT_BOND_MODE') or global_mode,
        spot_dify_url=os.environ.get('DIFY_SPOT_BOND_BASE_URL'),
        spot_dify_key=os.environ.get('DIFY_SPOT_BOND_API_KEY'),
        spot_workflow_name=os.environ.get('DIFY_SPOT_BOND_WORKFLOW_NAME', '华夏现券多券上下文识别'),
        spot_dsl_path=os.environ.get('DIFY_SPOT_BOND_DSL_PATH', 'dify/huaxia-spot-bond-context.yml'),
        spot_timeout=int(os.environ.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS', '300')),
        money_mode=os.environ.get('DIFY_MONEY_MODE') or global_mode,
        money_dify_url=os.environ.get('DIFY_MONEY_BASE_URL') or os.environ.get('DIFY_BASE_URL'),
        money_dify_key=os.environ.get('DIFY_MONEY_API_KEY') or os.environ.get('DIFY_API_KEY'),
        money_workflow_name=os.environ.get('DIFY_MONEY_WORKFLOW_NAME', '华夏资金上下文识别'),
        money_dsl_path=os.environ.get('DIFY_MONEY_DSL_PATH', 'dify/huaxia-context.yml'),
        money_timeout=int(os.environ.get('DIFY_MONEY_TIMEOUT_SECONDS', '300')),
        ca_file=os.environ.get('HTTP_CA_FILE'),
        env_file_path=env_file_path,
        max_workers=int(os.environ.get('PARSE_WORKERS', '8')),
        pusher=pusher,
        es_service=es_srv,
        db_store=db_store,
        kafka_bootstrap_servers=os.environ.get('KAFKA_BOOTSTRAP_SERVERS', ''),
        source_auth=source_auth,
        qidian_ingest_mode=os.environ.get('QIDIAN_INGEST_MODE', 'sync'),
        upstream_webhook_secret=os.environ.get('UPSTREAM_WEBHOOK_SECRET'),
        start_background_workers=start_background_tasks,
        journal_path=data_dir / 'sessions_journal.jsonl',
        logger=logger,
        llm_enabled=_parse_bool_flag(os.environ.get('LLM_ENABLED'), True),
        im_atomic_file_check=_parse_bool_flag(os.environ.get('IM_ATOMIC_FILE_CHECK'), True),
    )


def _build_test_engine(directory: Path, cfg_path: Path, cfg: dict,
                       local: SessionEngineHub | None = None) -> SessionEngineHub:
    """本地与联网各自拥有会话、媒体、线程池和输出。仅共享测试工作流和测试实体库。"""
    directory.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger('huaxia.tester.sandbox')
    # 测试消息正文不进入接收器业务日志。
    logger.setLevel(logging.WARNING)
    if local is None:
        sync_dir = Path(cfg.get('ES_SYNC_DIR') or ROOT / 'datasets' / 'es_sync_samples')
        service = EsFuzzyService(
            es_base_url=cfg.get('ES_BASE_URL'), es_api_key=cfg.get('ES_API_KEY'),
            es_index=cfg.get('ES_INDEX') or 'huaxia_tester_entities',
            es_timeout=int(cfg.get('ES_TIMEOUT_SECONDS', '10')),
            sync_dir=sync_dir if sync_dir.is_absolute() else ROOT / sync_dir,
            sync_schedule=cfg.get('ES_SYNC_SCHEDULE'), auto_start_scheduler=True,
            require_ok_file=_parse_bool_flag(cfg.get('ES_SYNC_REQUIRE_OK'), False),
            storage_path=directory / 'es_local_index.json', ca_file=cfg.get('HTTP_CA_FILE'),
            source_mode=cfg.get('MASTER_DATA_SOURCE_MODE') or 'file_schedule',
            db_source=MasterDataDbSource.from_env(cfg), use_env_credentials=False,
            preserve_existing=True, index_schema_path=_resolve_entity_index_schema_path(),
        )
    else:
        service = local.es_service
    store = UnifiedRelationalStore.from_sqlite(directory / 'huaxia_parse.sqlite3')
    try:
        return SessionEngineHub(
            tester_sandbox=True, workflow_source=local, env_file_path=cfg_path, tester_settings_snapshot=cfg,
            engine_mode=cfg.get('ENGINE_MODE') or 'auto', llm_enabled=_parse_bool_flag(cfg.get('LLM_ENABLED'), True),
            spot_mode=cfg.get('DIFY_SPOT_BOND_MODE'), money_mode=cfg.get('DIFY_MONEY_MODE'),
            spot_engine_driver='auto', repo_engine_driver='auto',
            spot_dify_url=cfg.get('DIFY_SPOT_BOND_BASE_URL'), spot_dify_key=cfg.get('DIFY_SPOT_BOND_API_KEY'),
            money_dify_url=cfg.get('DIFY_MONEY_BASE_URL'), money_dify_key=cfg.get('DIFY_MONEY_API_KEY'),
            spot_workflow_name=cfg.get('DIFY_SPOT_BOND_WORKFLOW_NAME'),
            money_workflow_name=cfg.get('DIFY_MONEY_WORKFLOW_NAME'),
            spot_dsl_path=cfg.get('DIFY_SPOT_BOND_DSL_PATH'), money_dsl_path=cfg.get('DIFY_MONEY_DSL_PATH'),
            spot_timeout=int(cfg.get('DIFY_SPOT_BOND_TIMEOUT_SECONDS', '300')),
            money_timeout=int(cfg.get('DIFY_MONEY_TIMEOUT_SECONDS', '300')),
            logger=logger, db_store=store, max_workers=4, es_service=service, im_atomic_file_check=True,
            media_store=MediaStore(directory / 'media', db_store=store),
            ca_file=cfg.get('HTTP_CA_FILE'), kafka_bootstrap_servers='',
            source_auth=SourceAuthRegistry(), parser_router=ParserMasterRouter(),
        )
    except BaseException:
        store.close()
        if local is None:
            service.stop_auto_sync_scheduler()
        raise


def _tester_config(hub, public_port):
    """预检和实际启动使用相同校验。此处不能认领队列或初始化测试库。"""
    port = int(os.environ.get('MSG_TESTER_INTERNAL_PORT') or 0)
    key = (os.environ.get('MSG_TESTER_INTERNAL_KEY') or '').strip()
    if not port:
        if any(os.getenv(k, '').strip() for k in ('MSG_TESTER_LIVE_COLLECTORS', 'MSG_TESTER_QTRADE_SECRETS_JSON')):
            raise ValueError('MSG_TESTER_INTERNAL_PORT_REQUIRED')
        return None
    if not 1 <= port <= 65535 or not key or port == public_port:
        raise ValueError('TESTER_INTERNAL_PORT_AND_KEY_REQUIRED')
    root = tester_paths(os.environ, ROOT)
    check_scope(root, hub)
    return root, port, key


@contextmanager
def tester_runtime(hub, options):
    """仅在部署显式启用时启动内部测试能力。禁止将启用失败的测试流量转回普通路径。"""
    if not options:
        yield None
        return
    root, port, key = options
    with ExitStack() as cleanup:
        cleanup.callback(exclusive_directory(root).close)
        cfg_path = root / 'tester.env'
        cfg = tester_settings(cfg_path, _parse_env_value)
        local = _build_test_engine(root / 'local', cfg_path, cfg)
        cleanup.callback(local.close)
        cleanup.callback(local.es_service.stop_auto_sync_scheduler)
        live = make_channel(local, lambda path, src: _build_test_engine(path, cfg_path, cfg, src), root, hub)
        if live:
            cleanup.callback(live.close)
        private = MsgReceiverHTTPServer(('127.0.0.1', port),
                                       make_receiver_handler(local, key, live=live, tester_private=True))
        cleanup.callback(private.server_close)
        listener = threading.Thread(target=private.serve_forever, name='tester-loopback', daemon=True)
        listener.start()
        cleanup.callback(private.shutdown)
        if live:
            live.start()
        hub.logger.info('[LIFECYCLE] tester loopback ready port=%d live=%s', port, bool(live))
        yield live


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description='华夏理财（现券+资金）独立纯后端消息接收与实时 Dify/DSL 解析服务')
    ap.add_argument('--env-file', default=os.environ.get('MSG_RECEIVER_ENV_FILE', 'msg_receiver.env'))
    ap.add_argument('--host', default=None)
    ap.add_argument('--port', type=int, default=None)
    ap.add_argument('--log-dir', default=None)
    ap.add_argument('--check-config', action='store_true', help='仅校验配置并输出 JSON 状态后退出')
    args = ap.parse_args(argv)

    resolved_env = load_env_file(Path(args.env_file))
    host = args.host or os.environ.get('MSG_RECEIVER_HOST', '127.0.0.1')
    port = args.port if args.port is not None else int(os.environ.get('MSG_RECEIVER_PORT', '18181'))
    raw_log_dir = args.log_dir or os.environ.get('MSG_RECEIVER_LOG_DIR', str(ROOT / 'outputs' / 'msg_receiver_runtime' / 'logs'))
    log_dir = Path(raw_log_dir) if Path(raw_log_dir).is_absolute() else (ROOT / raw_log_dir)
    api_token = (os.environ.get('MSG_RECEIVER_API_KEY') or '').strip() or None

    logger = setup_receiver_logger(log_dir)
    hub = build_hub_from_env(logger, env_file_path=resolved_env, start_background_tasks=not args.check_config)
    try:
        options = _tester_config(hub, port)
        if args.check_config:
            print(json.dumps({'event': 'check-config', 'status': 'ok', 'health': hub.health_snapshot(),
                              'tester_internal_port': options[1] if options else None}, ensure_ascii=False))
            return 0
        with tester_runtime(hub, options) as live:
            return _serve(hub, host, port, api_token, live)
    finally:
        hub.es_service.stop_auto_sync_scheduler()
        hub.close()
        logger.info('[LIFECYCLE] msg_receiver stopped cleanly')


def _serve(hub, host, port, api_token, live):
    logger = hub.logger
    server = MsgReceiverHTTPServer((host, port), make_receiver_handler(hub, api_token=api_token, live=live))
    stopping = threading.Event()

    def _on_signal(signum, _frame):
        logger.info('[LIFECYCLE] shutdown signal=%s received', signum)
        stopping.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, _on_signal)

    actual_host, actual_port = server.server_address
    logger.info(
        '[LIFECYCLE] msg_receiver started on http://%s:%d | mode=%s | spot=%s | money=%s | workers=%d | spot_endpoints=%s',
        actual_host,
        actual_port,
        hub.engine_mode,
        hub.health_snapshot()['spot_active_driver'],
        hub.health_snapshot()['money_active_driver'],
        hub.max_workers,
        hub.pusher.urls,
    )
    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        server.server_close()
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
