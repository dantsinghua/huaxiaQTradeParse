"""msg_receiver 公共配置、环境变量读写、日志初始化、审核标签与通用辅助。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

from huaxia.msg_receiver._facade import ROOT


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
