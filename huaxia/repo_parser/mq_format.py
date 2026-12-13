"""repo_parser 资金业务五路 Kafka 报文构造器与采集端原始消息写出器（纯标准库，零后置篡改）。

严格遵循《资金业务 Kafka 与数据同步改造说明及计划》：
1. 五路独立 Topic（严禁进入现券森浦 Quebee 三套队列）：
   - `huaxia.repo.deal`              : 资金询价与资金成交共用；未满足成交条件前只有 `inquiryId`（`INQ-...`），不出现 `dealId`；
                                       满足成交条件后在同一条上增加 `dealId`（`DL-...`）与 `tradeDate`，行方消费只取 `dealId` 非空即为成交；
                                       `inquiryId` 与 `dealId` 一旦分配终身不变（含后补产品户名、改要素、撤销）。
   - `huaxia.repo.quote`             : 资金行情（`QT-...`，改价/改量编号不变；我方据此发起询价时新询价 `sourceQuoteId` 指向该 `quoteId`）。
   - `huaxia.repo.collateral.match`  : 对券（`CM-...`，一次核对一张券单，券单增删沿用原号）。
   - `huaxia.repo.collateral.verify` : 验券（`CV-...`，关联 `matchId`，给出 `eligible` true/false/null 与 `discount` 折扣原文）。
   - `huaxia.repo.message`           : 采集端原始消息与 `reply` 引用段（收下后即写入，不等解析完成；同一会话同一 `message_id` 只发一次；
                                       心跳/通知/请求不下发；附件仅保留 `file_id`，绝不传文件字节；无业务对象的消息同样下发）。
2. 统一外层结构：`eventId`, `eventType`, `eventTime`, `sendTime`, `sessionId`, `messageId`, `replyToMessageId`, `data`。
3. 债券、产品、机构名称通过模糊匹配归一到标准名称、标准代码及业务库主键（`primary_key`）。
"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
from typing import Any

from huaxia.bond_parser.extractors import format_epoch_ms, format_trade_date_yyyymmdd
from huaxia.mq_publisher import resolve_repo_deal_topic
from huaxia.spot_bond_parser import split_code_market

REPO_TOPIC_DEAL_DEFAULT = 'huaxia.repo.deal'
REPO_TOPIC_QUOTE_DEFAULT = 'huaxia.repo.quote'
REPO_TOPIC_COLLATERAL_MATCH_DEFAULT = 'huaxia.repo.collateral.match'
REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT = 'huaxia.repo.collateral.verify'
REPO_TOPIC_MESSAGE_DEFAULT = 'huaxia.repo.message'
REPO_MQ_TOPIC_DEFAULT = REPO_TOPIC_DEAL_DEFAULT

ALL_REPO_KAFKA_TOPICS_DEFAULT: tuple[str, ...] = (
    REPO_TOPIC_DEAL_DEFAULT,
    REPO_TOPIC_QUOTE_DEFAULT,
    REPO_TOPIC_COLLATERAL_MATCH_DEFAULT,
    REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT,
    REPO_TOPIC_MESSAGE_DEFAULT,
)

_CN_TZ = timezone(timedelta(hours=8))
_NON_MESSAGE_POST_TYPES: frozenset[str] = frozenset({
    'meta_event',
    'heartbeat',
    'lifecycle',
    'notice',
    'request',
})


def get_configured_repo_topics(env: dict[str, str] | None = None) -> dict[str, str]:
    src = os.environ if env is None else env
    return {
        # 与 mq_publisher / ws_hub 共用同一解析：MQ_TOPIC_REPO_DEAL > MQ_TOPIC_REPO > 默认，排除 huaxia.parse.* 暂存名
        'deal': resolve_repo_deal_topic(src),
        'quote': (src.get('MQ_TOPIC_REPO_QUOTE') or REPO_TOPIC_QUOTE_DEFAULT).strip(),
        'collateral_match': (src.get('MQ_TOPIC_REPO_COLLATERAL_MATCH') or REPO_TOPIC_COLLATERAL_MATCH_DEFAULT).strip(),
        'collateral_verify': (src.get('MQ_TOPIC_REPO_COLLATERAL_VERIFY') or REPO_TOPIC_COLLATERAL_VERIFY_DEFAULT).strip(),
        'message': (src.get('MQ_TOPIC_REPO_MESSAGE') or REPO_TOPIC_MESSAGE_DEFAULT).strip(),
    }


def format_iso8601_cn(time_val: Any, fallback_ms: int | None = None) -> str:
    """将消息时间（ISO 字符串 / 秒或毫秒时间戳）统一规范为带时区的 ISO-8601 字符串（如 `2026-12-10T09:30:11+08:00`）。"""
    if isinstance(time_val, str):
        s = time_val.strip()
        if s and ('T' in s or '-' in s):
            try:
                dt = datetime.fromisoformat(s.replace('Z', '+00:00'))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=_CN_TZ)
                return dt.isoformat(timespec='seconds' if dt.microsecond == 0 else 'milliseconds')
            except ValueError:
                pass
    ms = fallback_ms if (isinstance(fallback_ms, int) and fallback_ms > 0) else format_epoch_ms(time_val)
    dt = datetime.fromtimestamp(ms / 1000.0, tz=_CN_TZ)
    return dt.isoformat(timespec='milliseconds' if (ms % 1000) else 'seconds')


def _now_iso8601_cn() -> str:
    return datetime.now(_CN_TZ).isoformat(timespec='seconds')


def extract_reply_to_message_id(message: dict[str, Any]) -> str:
    """从消息字典或 OneBot `message` 段数组中提取被引用的原消息编号，无引用时返回空字符串。"""
    direct = str(message.get('reply_to_message_id') or message.get('replyToMessageId') or '').strip()
    if direct:
        return direct
    ref = message.get('reply_reference')
    if isinstance(ref, dict):
        rmid = str(ref.get('message_id') or '').strip()
        if rmid:
            return rmid
    segs = message.get('message')
    if isinstance(segs, list):
        for seg in segs:
            if isinstance(seg, dict) and seg.get('type') == 'reply':
                d = seg.get('data') if isinstance(seg.get('data'), dict) else {}
                rid = str(d.get('id') or '').strip()
                if rid:
                    return rid
    return ''


_CROCKFORD32 = '0123456789ABCDEFGHJKMNPQRSTVWXYZ'


def repo_session_short_hash(session_id: str, session_epoch: str = '', *, domain: str = 'money_market', ledger_date: str = '') -> str:
    """会话短哈希（6 位 Crockford Base32，大写，30 bit），用于让资金业务编号与 eventId 跨会话唯一。

    种子 = `domain|session_id`，会话被重置过（session_epoch 非空）时追加 `|epoch`，资金业务账本再追加 `|账本建立日`。
    纯函数：同样的输入永远得到同样的结果，可离线复现。
    """
    seed = f'{domain}|{session_id}'
    if session_epoch:
        seed += f'|{session_epoch}'
    if ledger_date:
        seed += f'|{ledger_date}'
    n = int.from_bytes(hashlib.sha256(seed.encode('utf-8')).digest()[:4], 'big') >> 2
    out = []
    for _ in range(6):
        out.append(_CROCKFORD32[n & 31])
        n >>= 5
    return ''.join(reversed(out))


def _strip_session_prefix(mid: str, session_id: str) -> str:
    s = str(mid or '').strip()
    pref = f'{session_id}:'
    if session_id and s.startswith(pref):
        return s[len(pref):]
    return s


def repo_wire_message_ids(message: dict[str, Any], session_id: str) -> tuple[str, str]:
    """资金业务 Topic 外层的 `(messageId, replyToMessageId)`：采集端原始 message_id（与 huaxia.repo.message 一致）。

    优先 `message['im']['message_id']`；否则去掉内部编号的 `{session_id}:` 前缀。引用编号同样去前缀。
    """
    im = message.get('im') if isinstance(message.get('im'), dict) else {}
    wire_mid = str(im.get('message_id') or '').strip() or _strip_session_prefix(str(message.get('message_id') or ''), session_id)
    wire_reply = _strip_session_prefix(extract_reply_to_message_id(message), session_id)
    return wire_mid, wire_reply


def _make_repo_mq_envelope_item(
    *,
    topic: str,
    route: str,
    event_type: str,
    session_id: str,
    session_epoch: str,
    message_id: str,
    reply_to_message_id: str,
    send_time_iso: str,
    send_time_ms: int,
    date_tag: str,
    sub_key: str,
    data: dict[str, Any],
    event_seq_hint: int = 1,
    id_scope: str | None = None,
) -> dict[str, Any]:
    seed = f'repo-mq|{topic}|{event_type}|{session_id}|{session_epoch}|{message_id}|{sub_key}'
    digest = hashlib.sha256(seed.encode('utf-8')).hexdigest()
    scope = id_scope or repo_session_short_hash(session_id, session_epoch)
    # eventId 全局唯一：会话（账本）短哈希 + 会话内序号 + 内容摘要；同时是 hx_mq_outbox 主键，碰撞会被当成重复而丢消息
    event_id = f'mq-{date_tag}-{scope}-{event_seq_hint:04d}-{digest[:6]}'
    payload = {
        'eventId': event_id,
        'eventType': event_type,
        'eventTime': _now_iso8601_cn(),
        'sendTime': send_time_iso,
        'sessionId': session_id,
        'messageId': message_id,
        'replyToMessageId': reply_to_message_id,
        'data': copy.deepcopy(data),
    }
    payload_json = json.dumps(payload, ensure_ascii=False, allow_nan=False)
    payload_sha256 = hashlib.sha256(payload_json.encode('utf-8')).hexdigest()
    return {
        'mq_message_id': event_id,
        'topic': topic,
        'route': route,
        'domain': 'money_market',
        'parser_service': 'repo_parser',
        'partition_key': f'money_market::{session_id}',
        'message_id': message_id,
        'sub_key': sub_key,
        'send_time_ms': int(send_time_ms),
        'payload': payload,
        'payload_json': payload_json,
        'payload_sha256': payload_sha256,
    }


def _entity_primary_key(ent: dict[str, Any] | None) -> str:
    if not isinstance(ent, dict):
        return ''
    for k in ('primary_key', 'business_id', 'code', 'entity_id'):
        v = str(ent.get(k) or '').strip()
        if v:
            return v
    return ''


def _entity_standard_name(ent: dict[str, Any] | None, raw_fallback: str = '') -> str:
    if isinstance(ent, dict):
        name = str(ent.get('short_name') or ent.get('full_name') or '').strip()
        if name:
            return name
    return str(raw_fallback or '').strip()


def _resolve_entity_alignment(
    raw_name: str,
    slot_entity: dict[str, Any] | None,
    fuzzy_service: Any | None,
    preferred_types: tuple[str, ...],
) -> tuple[str, str, str]:
    """返回 `(对齐后标准名称, 业务库主键 primary_key, 标准代码 code)`。"""
    raw_clean = str(raw_name or '').strip()
    ent = slot_entity if (isinstance(slot_entity, dict) and slot_entity.get('match_status') != 'ambiguous') else None
    if ent is None and raw_clean and fuzzy_service is not None and hasattr(fuzzy_service, 'lookup_best_entity'):
        try:
            cand = fuzzy_service.lookup_best_entity(raw_clean, preferred_types)
            if isinstance(cand, dict) and cand.get('match_status') != 'ambiguous' and float(cand.get('score') or 0.0) >= 0.80:
                ent = cand
        except Exception:  # noqa: BLE001
            ent = None
    if isinstance(ent, dict) and ent.get('match_status') != 'ambiguous':
        std_name = _entity_standard_name(ent, raw_clean)
        pk = _entity_primary_key(ent)
        code = str(ent.get('code') or '').strip()
        return std_name, pk, code
    return raw_clean, '', ''


def evaluate_repo_deal_condition(
    inq: dict[str, Any],
    active_deal: dict[str, Any] | None,
    *,
    rule_mode: str | None = None,
) -> bool:
    """按行方可配置的成交条件判定规则决定何时生成 `dealId`：
    - `confirmed_or_oral` (默认): 四核心要素（方向、期限、金额、利率）齐备且解析状态 `confirmed` 或存在口头确认成交单 `active_deal`；
    - `oral_required`           : 必须经对话口头明确确认成交（`confirmation_stage == 'oral_done'`）且四要素齐备；
    - `four_elements_and_account`: 四核心要素 + 至少确认一方产品户名称（`our_account_raw` 或 `counterparty_account_raw`）。
    行方下游消费 `huaxia.repo.deal` 时只需取 `dealId` 非空即为成交。
    """
    mode = (rule_mode or os.environ.get('REPO_DEAL_CONDITION_RULE') or 'confirmed_or_oral').strip().lower()
    inf = inq.get('fields') or {}
    has_four = all(
        inf.get(k) not in (None, '')
        for k in ('funding_direction', 'tenor', 'amount_wan', 'rate_pct')
    )
    if not has_four:
        return False
    if mode == 'oral_required':
        return bool(active_deal and active_deal.get('confirmation_stage') == 'oral_done')
    if mode == 'four_elements_and_account':
        has_acct = bool(str(inf.get('our_account_raw') or '').strip() or str(inf.get('counterparty_account_raw') or '').strip())
        return has_acct and (inq.get('status') == 'confirmed' or active_deal is not None)
    return bool(inq.get('status') == 'confirmed' or active_deal is not None)


def _alloc_prefixed_id(ledger: dict[str, Any], counter_key: str, prefix: str, date_tag: str) -> str:
    """分配资金业务编号 `{prefix}-{yyyyMMdd}-{会话短哈希6位}-{seq:04d}`（全局唯一）。

    seq 为账本内计数；短哈希取自账本的 `id_scope`（见 build_repo_mq_messages），不同会话、同一会话不同账本互不重号。
    """
    counters = ledger.setdefault('counters', {})
    seq = int(counters.get(counter_key) or 0) + 1
    counters[counter_key] = seq
    scope = str(ledger.get('id_scope') or '').strip()
    if scope:
        return f'{prefix}-{date_tag}-{scope}-{seq:04d}'
    return f'{prefix}-{date_tag}-{seq:04d}'


def _bond_code_consistent(raw_code: str, entity: dict[str, Any] | None) -> bool:
    """原文有完整券码（6–12 位数字，可带市场后缀）时，实体券码的数字部分必须与之完全一致。"""
    raw_digits = re.match(r'\s*(\d{6,12})(?:\.[A-Za-z]{2,4})?\s*$', str(raw_code or ''))
    if not raw_digits or not isinstance(entity, dict):
        return True
    ent_code = str(entity.get('code') or entity.get('bond_code') or entity.get('matched_value') or '').strip()
    ent_digits = re.match(r'\s*(\d{6,12})', ent_code)
    return bool(ent_digits) and ent_digits.group(1) == raw_digits.group(1)


def _parse_collateral_eligibility(raw_elig: Any) -> bool | None:
    """严格遵循《说明及计划》第 263 行：可押 true，不可押 false，消息里没有时为 null，不补写。"""
    if isinstance(raw_elig, bool):
        return raw_elig
    if raw_elig is None:
        return None
    s = str(raw_elig).strip()
    if not s or s in ('待核验', '未知', 'unknown', 'pending'):
        return None
    if s in ('通过', '合格', '可质押', '可押', '可以押', '是', 'true', 'True'):
        return True
    if s in ('不通过', '不合格', '不可质押', '不可押', '不能押', '否', 'false', 'False'):
        return False
    return None


def _format_discount_str(b: dict[str, Any]) -> str:
    raw_d = str(b.get('discount_raw') or '').strip()
    if raw_d:
        m_num = re.fullmatch(r'(\d+(?:\.\d+)?)\s*[%％折]?', raw_d)
        if m_num:
            return m_num.group(1)
        return raw_d
    ratio = b.get('discount_ratio')
    if isinstance(ratio, (int, float)) and not isinstance(ratio, bool) and ratio > 0:
        return f'{float(ratio) * 100:g}'
    return ''


def build_repo_mq_messages(
    enriched_result: dict[str, Any],
    *,
    message: dict[str, Any],
    session_id: str,
    session_epoch: str = '',
    es_resolved: dict[str, Any] | None = None,
    fuzzy_service: Any | None = None,
    business_rows: list[dict[str, Any]] | None = None,
    topics_override: dict[str, str] | None = None,
    deal_condition_rule: str | None = None,
) -> list[dict[str, Any]]:
    """在 `repo_parser` 解析动作内，生成资金业务四路业务 Kafka 消息（`deal` / `quote` / `collateral.match` / `collateral.verify`），
    并将跨轮持久化的业务编号账本写入 `enriched_result['state']['_repo_mq_ledger']`。
    """
    del business_rows
    if enriched_result.get('processing_status') in ('security_blocked', 'duplicate'):
        return []

    topics = {**get_configured_repo_topics(), **(topics_override or {})}
    state = enriched_result.setdefault('state', {}) if isinstance(enriched_result.get('state'), dict) else {}
    ledger = state.setdefault('_repo_mq_ledger', {
        'counters': {},
        'inquiries': {},   # internal_iid -> {inquiry_id, deal_id, trade_date, source_quote_id, last_snapshot}
        'quotes': {},      # quote_slot_key -> {quote_id, source_message_id, direction, tenor, last_snapshot}
        'collaterals': {}, # record_id -> {match_id, verify_id, inquiry_id, last_match_snap, last_verify_snap}
    })

    msg_id = str(message.get('message_id') or '').strip()
    reply_to_id = extract_reply_to_message_id(message)
    # 账本匹配用内部编号（与引擎 source_message_id 一致）；Kafka 外层 messageId/replyToMessageId 用采集端原始编号
    wire_msg_id, wire_reply_id = repo_wire_message_ids(message, session_id)
    raw_st = message.get('send_time_ms') if message.get('send_time_ms') is not None else message.get('sendTime')
    eff_time_src = raw_st if (raw_st is not None and str(raw_st).strip() != '') else message.get('message_time')
    send_time_ms = format_epoch_ms(eff_time_src)
    send_time_iso = format_iso8601_cn(message.get('message_time') or eff_time_src, fallback_ms=send_time_ms)
    date_tag = format_trade_date_yyyymmdd(eff_time_src) or datetime.now(_CN_TZ).strftime('%Y%m%d')
    # 编号作用域：账本首次使用时固定（会话 + epoch + 账本建立日），之后不变；保证跨会话、跨日桶账本不重号
    ledger_date = str(ledger.setdefault('id_date', date_tag) or date_tag)
    id_scope = str(ledger.get('id_scope') or '').strip()
    if not id_scope:
        id_scope = repo_session_short_hash(session_id, session_epoch, ledger_date=ledger_date)
        ledger['id_scope'] = id_scope

    our_trader_default = str(message.get('our_trader_name') or message.get('source_account_id') or '').strip()
    cp_inst_default = str(message.get('counterparty_name') or '').strip()
    msg_dir = str(message.get('message_direction') or 'sent').strip().lower()

    es_info = es_resolved or enriched_result.get('es_entity_recognitions') or {}
    es_slots = es_info.get('slots') or {}
    our_acc_slot = es_slots.get('our_account') or es_info.get('our_account_entity')
    cp_acc_slot = es_slots.get('counterparty_account') or es_info.get('counterparty_account_entity')
    cp_inst_slot = es_slots.get('counterparty_institution') or es_info.get('counterparty_institution_entity')
    bond_lookup = es_info.get('bond_lookup') or {}

    mq_items: list[dict[str, Any]] = []

    # =========================================================================
    # 1. 资金行情 -> Topic: huaxia.repo.quote (quote.created / quote.updated / quote.cancelled)
    # =========================================================================
    quotes_ledger: dict[str, dict[str, Any]] = ledger.setdefault('quotes', {})
    raw_quotes = [q for q in (enriched_result.get('quote_results') or []) if isinstance(q, dict)]
    slots_used_in_message: set[str] = set()
    for q_idx, q in enumerate(raw_quotes):
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        q_dir = str(qf.get('funding_direction') or q.get('funding_direction') or '').strip()
        q_tenor = str(qf.get('tenor') or q.get('tenor') or ','.join(qf.get('tenor_options') or q.get('tenor_options') or [])).strip()
        q_amt = qf.get('amount_wan') if qf.get('amount_wan') is not None else q.get('amount_wan')
        q_rate = qf.get('rate_pct') if qf.get('rate_pct') is not None else q.get('rate_pct')
        q_status_raw = str(q.get('status') or 'active').strip().lower()
        q_status = 'cancelled' if q_status_raw in ('cancelled', 'withdrawn') else 'active'

        raw_inst = str(
            qf.get('quote_party_raw')
            or q.get('quote_party_raw')
            or (cp_inst_default if msg_dir == 'received' else our_trader_default)
        ).strip()
        inst_std, inst_pk, _ = _resolve_entity_alignment(raw_inst, cp_inst_slot if msg_dir == 'received' else None, fuzzy_service, ('institution',))

        # 同一方向+期限（或引用被改价的原行情消息 / base_quote_id）复用同一个 QT- 编号
        slot_key = ''
        if reply_to_id:
            for k_ex, v_ex in quotes_ledger.items():
                if reply_to_id == v_ex.get('source_message_id') or reply_to_id in (v_ex.get('message_ids') or []):
                    slot_key = k_ex
                    break
        if not slot_key and q.get('base_quote_id'):
            base_qid = str(q.get('base_quote_id') or '').strip()
            for k_ex, v_ex in quotes_ledger.items():
                if base_qid in (v_ex.get('internal_quote_ids') or []):
                    slot_key = k_ex
                    break
        if not slot_key:
            slot_key = f'{inst_std or raw_inst}|{q_dir}|{q_tenor}' if (q_dir or q_tenor) else str(q.get('quote_id') or f'q-{q_idx}')
        # 同一条消息内的多行行情（如「出隔夜 2e AAA / 出隔夜 0.7e 押存单」）各自建 QT，后一行不得覆盖前一行
        if slot_key in slots_used_in_message:
            slot_key = f'{slot_key}|{msg_id or "msg"}#{q_idx}'
        slots_used_in_message.add(slot_key)

        existing_q = quotes_ledger.get(slot_key)
        is_new_q = existing_q is None
        if is_new_q:
            qid = _alloc_prefixed_id(ledger, 'quote', 'QT', date_tag)
            existing_q = {
                'quote_id': qid,
                'source_message_id': msg_id,
                'message_ids': [msg_id] if msg_id else [],
                'internal_quote_ids': [str(q.get('quote_id'))] if q.get('quote_id') else [],
                'direction': q_dir,
                'tenor': q_tenor,
                'last_snapshot': None,
            }
            quotes_ledger[slot_key] = existing_q
        else:
            qid = str(existing_q['quote_id'])
            if msg_id and msg_id not in existing_q.setdefault('message_ids', []):
                existing_q['message_ids'].append(msg_id)
            if q.get('quote_id') and str(q['quote_id']) not in existing_q.setdefault('internal_quote_ids', []):
                existing_q['internal_quote_ids'].append(str(q['quote_id']))
            # 后一条消息未出现的字段保持此前已确定的值
            prev_q_snap = existing_q.get('last_snapshot') or {}
            if not q_dir:
                q_dir = str(prev_q_snap.get('direction') or '')
            if not q_tenor:
                q_tenor = str(prev_q_snap.get('tenor') or '')
            if q_amt is None:
                q_amt = prev_q_snap.get('amountWan')
            if q_rate is None:
                q_rate = prev_q_snap.get('ratePct')
            if not inst_std:
                inst_std = str(prev_q_snap.get('institution') or '')
                inst_pk = str(prev_q_snap.get('institutionId') or '')

        q_data: dict[str, Any] = {
            'quoteId': qid,
            'status': q_status,
            'direction': q_dir,
            'tenor': q_tenor,
            'amountWan': float(q_amt) if isinstance(q_amt, (int, float)) and not isinstance(q_amt, bool) else None,
            'ratePct': float(q_rate) if isinstance(q_rate, (int, float)) and not isinstance(q_rate, bool) else None,
            'institution': inst_std,
            'institutionId': inst_pk,
            'quotedAt': send_time_iso,
        }
        compare_snap = {k: v for k, v in q_data.items() if k != 'quotedAt'}
        if not is_new_q and existing_q.get('last_snapshot') == compare_snap:
            continue
        existing_q['last_snapshot'] = compare_snap
        existing_q['direction'] = q_dir
        existing_q['tenor'] = q_tenor
        q_version = int(existing_q.get('version') or 0) + 1
        existing_q['version'] = q_version
        q_data = {'quoteId': qid, 'version': q_version, **{k: v for k, v in q_data.items() if k != 'quoteId'}}

        q_ev_type = 'quote.cancelled' if q_status == 'cancelled' else ('quote.created' if is_new_q else 'quote.updated')
        ev_seq = int(ledger.setdefault('counters', {}).get('event', 0)) + 1
        ledger['counters']['event'] = ev_seq
        mq_items.append(_make_repo_mq_envelope_item(
            topic=topics['quote'],
            route='repo_quote',
            event_type=q_ev_type,
            session_id=session_id,
            session_epoch=session_epoch,
            message_id=wire_msg_id,
            reply_to_message_id=wire_reply_id,
            send_time_iso=send_time_iso,
            send_time_ms=send_time_ms,
            date_tag=date_tag,
            sub_key=f'quote-{q_idx}-{qid}',
            data=q_data,
            event_seq_hint=ev_seq,
            id_scope=id_scope,
        ))

    # =========================================================================
    # 2. 资金询价与成交合一 -> Topic: huaxia.repo.deal
    #    (inquiry.created / inquiry.updated / inquiry.cancelled / deal.created / deal.updated / deal.cancelled)
    # =========================================================================
    inq_ledger: dict[str, dict[str, Any]] = ledger.setdefault('inquiries', {})
    state_deals = [d for d in (state.get('deals') or []) if isinstance(d, dict)]
    turn_deals = [d for d in (enriched_result.get('deal_results') or []) if isinstance(d, dict)]
    deal_by_iid: dict[str, dict[str, Any]] = {}
    for d in [*state_deals, *turn_deals]:
        diid = str(d.get('inquiry_id') or '').strip()
        if diid:
            deal_by_iid[diid] = d

    state_inqs = [i for i in (state.get('inquiries') or []) if isinstance(i, dict) and i.get('inquiry_id')]
    cur_inqs = [i for i in (enriched_result.get('current_results') or []) if isinstance(i, dict) and i.get('inquiry_id')]
    merged_inqs_map: dict[str, dict[str, Any]] = {}
    for src_i in [*state_inqs, *cur_inqs]:
        merged_inqs_map[str(src_i['inquiry_id'])] = src_i

    for i_idx, (internal_iid, inq) in enumerate(merged_inqs_map.items()):
        inf = inq.get('fields') or {}
        rec_entry = inq_ledger.get(internal_iid)
        is_new_inq = rec_entry is None

        # 识别是否来源于会话内一条已有资金行情 (sourceQuoteId)
        src_quote_id = str(rec_entry.get('source_quote_id') or '') if rec_entry else ''
        if is_new_inq and quotes_ledger:
            f_dir_now = str(inf.get('funding_direction') or '').strip()
            t_now = str(inf.get('tenor') or '').strip()
            if reply_to_id:
                for q_meta in reversed(list(quotes_ledger.values())):
                    if reply_to_id == q_meta.get('source_message_id') or reply_to_id in (q_meta.get('message_ids') or []):
                        src_quote_id = str(q_meta['quote_id'])
                        break
            if not src_quote_id:
                for q_meta in reversed(list(quotes_ledger.values())):
                    qd = str(q_meta.get('direction') or '')
                    qt = str(q_meta.get('tenor') or '')
                    # 行情方向为我方看到的方向或对手报出方向，期限吻合即自动关联
                    if (not qt or not t_now or qt == t_now) and q_meta.get('source_message_id') != msg_id:
                        if not qd or not f_dir_now or qd in (f_dir_now, '出' if f_dir_now == '借' else '借'):
                            src_quote_id = str(q_meta['quote_id'])
                            break

        if is_new_inq:
            ext_inq_id = _alloc_prefixed_id(ledger, 'inquiry', 'INQ', date_tag)
            rec_entry = {
                'inquiry_id': ext_inq_id,
                'deal_id': '',
                'trade_date': '',
                'source_quote_id': src_quote_id,
                'last_snapshot': None,
            }
            inq_ledger[internal_iid] = rec_entry
        else:
            ext_inq_id = str(rec_entry['inquiry_id'])

        prev_snap = rec_entry.get('last_snapshot') or {}
        linked_deal = deal_by_iid.get(internal_iid)
        raw_inq_status = str(inq.get('status') or 'draft').strip().lower()
        is_cancelled = (
            raw_inq_status == 'cancelled'
            or (linked_deal is not None and str(linked_deal.get('status') or '') in ('withdrawn', 'cancelled'))
        )

        # 渐进补齐：后一条消息未出现的字段保持此前已确定的值；尚不知道的金额/利率为 None (JSON null)，绝不填 0
        direction = str(inf.get('funding_direction') or prev_snap.get('direction') or '').strip()
        tenor = str(inf.get('tenor') or prev_snap.get('tenor') or '').strip()
        amt_raw = inf.get('amount_wan')
        amt_val = float(amt_raw) if isinstance(amt_raw, (int, float)) and not isinstance(amt_raw, bool) else prev_snap.get('amountWan')
        rate_raw = inf.get('rate_pct')
        rate_val = float(rate_raw) if isinstance(rate_raw, (int, float)) and not isinstance(rate_raw, bool) else prev_snap.get('ratePct')

        our_prod_raw = str(inf.get('our_account_raw') or '').strip()
        our_prod_std, our_prod_pk, _ = _resolve_entity_alignment(
            our_prod_raw,
            our_acc_slot if our_prod_raw else None,
            fuzzy_service,
            ('product', 'plan', 'institution'),
        )
        if not our_prod_std and prev_snap.get('ourProduct'):
            our_prod_std = str(prev_snap.get('ourProduct') or '')
            our_prod_pk = str(prev_snap.get('ourProductId') or '')

        cp_prod_raw = str(inf.get('counterparty_account_raw') or '').strip()
        cp_prod_std, cp_prod_pk, _ = _resolve_entity_alignment(
            cp_prod_raw,
            cp_acc_slot if cp_prod_raw else None,
            fuzzy_service,
            ('plan', 'product', 'institution'),
        )
        if not cp_prod_std and prev_snap.get('counterpartyProduct'):
            cp_prod_std = str(prev_snap.get('counterpartyProduct') or '')
            cp_prod_pk = str(prev_snap.get('counterpartyProductId') or '')

        cp_inst_raw = str(inf.get('counterparty_institution_raw') or cp_inst_default).strip()
        cp_inst_std, cp_inst_pk, _ = _resolve_entity_alignment(
            cp_inst_raw,
            cp_inst_slot,
            fuzzy_service,
            ('institution',),
        )
        if not cp_inst_std and prev_snap.get('counterpartyInstitution'):
            cp_inst_std = str(prev_snap.get('counterpartyInstitution') or '')
            cp_inst_pk = str(prev_snap.get('counterpartyInstitutionId') or '')

        our_trader = str(inf.get('our_trader_raw') or prev_snap.get('ourTrader') or our_trader_default).strip()
        cp_trader = str(inf.get('counterparty_trader_raw') or prev_snap.get('counterpartyTrader') or '').strip()

        had_deal_before = bool(rec_entry.get('deal_id'))
        deal_satisfied_now = (not is_cancelled) and evaluate_repo_deal_condition(
            inq,
            linked_deal,
            rule_mode=deal_condition_rule,
        )
        newly_dealt = False
        if not had_deal_before and deal_satisfied_now:
            rec_entry['deal_id'] = _alloc_prefixed_id(ledger, 'deal', 'DL', date_tag)
            rec_entry['trade_date'] = date_tag
            newly_dealt = True

        ext_deal_id = str(rec_entry.get('deal_id') or '')
        has_deal = bool(ext_deal_id)

        if is_cancelled:
            eff_status = 'cancelled'
        elif has_deal:
            eff_status = 'confirmed'
        else:
            eff_status = 'open'

        d_payload: dict[str, Any] = {'inquiryId': ext_inq_id}
        if has_deal:
            # 规范铁律：满足成交条件后才出现 dealId，出现后终身不变（含改产品名与撤销）；未满足前绝不出现 dealId 键！
            d_payload['dealId'] = ext_deal_id
        d_payload.update({
            'status': eff_status,
            'direction': direction,
            'tenor': tenor,
            'amountWan': amt_val,
            'ratePct': rate_val,
            'ourProduct': our_prod_std,
            'ourProductId': our_prod_pk,
            'counterpartyProduct': cp_prod_std,
            'counterpartyProductId': cp_prod_pk,
            'counterpartyInstitution': cp_inst_std,
            'counterpartyInstitutionId': cp_inst_pk,
            'ourTrader': our_trader,
            'counterpartyTrader': cp_trader,
            'sourceQuoteId': str(rec_entry.get('source_quote_id') or ''),
        })
        if has_deal:
            d_payload['tradeDate'] = str(rec_entry.get('trade_date') or date_tag)

        if not is_new_inq and rec_entry.get('last_snapshot') == d_payload:
            continue
        rec_entry['last_snapshot'] = copy.deepcopy(d_payload)
        d_version = int(rec_entry.get('version') or 0) + 1
        rec_entry['version'] = d_version
        d_id_keys = ('inquiryId', 'dealId')
        d_payload = {
            **{k: d_payload[k] for k in d_id_keys if k in d_payload},
            'version': d_version,
            **{k: v for k, v in d_payload.items() if k not in d_id_keys},
        }

        if has_deal:
            if is_cancelled:
                d_ev_type = 'deal.cancelled'
            elif newly_dealt:
                d_ev_type = 'deal.created'
            else:
                d_ev_type = 'deal.updated'
        else:
            if is_cancelled:
                d_ev_type = 'inquiry.cancelled'
            elif is_new_inq:
                d_ev_type = 'inquiry.created'
            else:
                d_ev_type = 'inquiry.updated'

        ev_seq = int(ledger.setdefault('counters', {}).get('event', 0)) + 1
        ledger['counters']['event'] = ev_seq
        mq_items.append(_make_repo_mq_envelope_item(
            topic=topics['deal'],
            route='repo_deal' if has_deal else 'repo_inquiry',
            event_type=d_ev_type,
            session_id=session_id,
            session_epoch=session_epoch,
            message_id=wire_msg_id,
            reply_to_message_id=wire_reply_id,
            send_time_iso=send_time_iso,
            send_time_ms=send_time_ms,
            date_tag=date_tag,
            sub_key=f'deal-{i_idx}-{ext_inq_id}',
            data=d_payload,
            event_seq_hint=ev_seq,
            id_scope=id_scope,
        ))

    # 获取当前会话最新活跃的外部 inquiryId 供对券/验券自动关联
    active_ext_inq_id = ''
    for internal_iid in reversed(list(merged_inqs_map.keys())):
        meta = inq_ledger.get(internal_iid)
        if meta and (meta.get('last_snapshot') or {}).get('status') != 'cancelled':
            active_ext_inq_id = str(meta['inquiry_id'])
            break

    # =========================================================================
    # 3. 对券 (`huaxia.repo.collateral.match`) 与 验券 (`huaxia.repo.collateral.verify`)
    # =========================================================================
    col_ledger: dict[str, dict[str, Any]] = ledger.setdefault('collaterals', {})
    raw_collaterals = [c for c in (enriched_result.get('collateral_results') or []) if isinstance(c, dict)]
    for c_idx, c_rec in enumerate(raw_collaterals):
        # 仅处理本轮触发/更新的券单记录
        src_mids = list(c_rec.get('source_message_ids') or [])
        is_touched = (str(c_rec.get('source_message_id') or '') == msg_id) or (msg_id in src_mids)
        if not is_touched:
            continue
        bond_items_in = [b for b in (c_rec.get('bond_items') or []) if isinstance(b, dict)]
        if not bond_items_in:
            continue

        rec_key = str(c_rec.get('record_id') or '')
        if not rec_key and reply_to_id:
            for k_c, v_c in col_ledger.items():
                if msg_id in (v_c.get('message_ids') or []) or reply_to_id in (v_c.get('message_ids') or []):
                    rec_key = k_c
                    break
        if not rec_key:
            # 若同一会话已有活跃对券单且本条为验券回复（COLLATERAL_RESULT），自动挂接最新对券单
            if c_rec.get('kind') == 'COLLATERAL_RESULT' and col_ledger:
                rec_key = next(reversed(col_ledger.keys()))
            else:
                rec_key = f'col-{c_idx}'

        c_entry = col_ledger.get(rec_key)
        if c_entry is None:
            c_entry = {
                'match_id': '',
                'verify_id': '',
                'inquiry_id': active_ext_inq_id,
                'message_ids': [],
                'last_match_snap': None,
                'last_verify_snap': None,
            }
            col_ledger[rec_key] = c_entry
        elif active_ext_inq_id and not c_entry.get('inquiry_id'):
            c_entry['inquiry_id'] = active_ext_inq_id
        if msg_id and msg_id not in c_entry['message_ids']:
            c_entry['message_ids'].append(msg_id)

        match_bonds: list[dict[str, Any]] = []
        verify_bonds: list[dict[str, Any]] = []
        has_any_verify_conclusion = (c_rec.get('kind') == 'COLLATERAL_RESULT')

        for b in bond_items_in:
            raw_bcode = str(b.get('bond_code') or '').strip()
            raw_bmkt = str(b.get('market') or '').strip()
            raw_bname = str(b.get('bond_name_raw') or '').strip()
            comb_code = f'{raw_bcode}.{raw_bmkt}' if (raw_bcode and raw_bmkt and '.' not in raw_bcode) else raw_bcode

            b_ent = b.get('es_entity') or bond_lookup.get(comb_code) or bond_lookup.get(raw_bcode) or bond_lookup.get(raw_bname)
            if isinstance(b_ent, dict) and b_ent.get('match_status') == 'ambiguous':
                b_ent = None
            # 原文已给出完整券码时以券码精确匹配为准：候选券码不同则不采用模糊结果
            if isinstance(b_ent, dict) and not _bond_code_consistent(raw_bcode, b_ent):
                b_ent = None
            if b_ent is None and fuzzy_service is not None and hasattr(fuzzy_service, 'lookup_best_entity'):
                q_tok = comb_code or raw_bcode or raw_bname
                if q_tok:
                    try:
                        cand_b = fuzzy_service.lookup_best_entity(q_tok, ('bond',))
                        if (isinstance(cand_b, dict) and cand_b.get('match_status') != 'ambiguous' and float(cand_b.get('score') or 0.0) >= 0.75
                                and _bond_code_consistent(raw_bcode, cand_b)):
                            b_ent = cand_b
                    except Exception:  # noqa: BLE001
                        b_ent = None

            if isinstance(b_ent, dict) and b_ent.get('match_status') != 'ambiguous':
                std_bcode = str(b_ent.get('code') or comb_code).strip()
                std_bname = _entity_standard_name(b_ent, raw_bname)
                b_pk = _entity_primary_key(b_ent)
            else:
                c_part, m_part = split_code_market(comb_code)
                std_bcode = f'{c_part}.{m_part}' if (c_part and m_part) else (comb_code if '.' in comb_code else raw_bcode)
                std_bname = raw_bname
                b_pk = ''

            face_raw = b.get('face_amount_wan')
            face_val = float(face_raw) if isinstance(face_raw, (int, float)) and not isinstance(face_raw, bool) else None
            elig_bool = _parse_collateral_eligibility(b.get('eligibility'))
            disc_str = _format_discount_str(b)
            if elig_bool is not None or disc_str != '':
                has_any_verify_conclusion = True

            match_bonds.append({
                'bondCode': std_bcode,
                'bondName': std_bname,
                'bondId': b_pk,
                'faceAmountWan': face_val,
            })
            verify_bonds.append({
                'bondCode': std_bcode,
                'bondName': std_bname,
                'bondId': b_pk,
                'eligible': elig_bool,
                'discount': disc_str,
            })

        # 3a. 若是新提交券单或券单面额/列表有增删变化 -> 写对券 Topic `huaxia.repo.collateral.match`
        is_pure_verify_reply = (c_rec.get('kind') == 'COLLATERAL_RESULT' and bool(c_entry.get('match_id')))
        if not is_pure_verify_reply or c_entry.get('last_match_snap') != match_bonds:
            is_new_match = not bool(c_entry.get('match_id'))
            if is_new_match:
                c_entry['match_id'] = _alloc_prefixed_id(ledger, 'collateral_match', 'CM', date_tag)
            if is_new_match or (not is_pure_verify_reply and c_entry.get('last_match_snap') != match_bonds):
                c_entry['last_match_snap'] = copy.deepcopy(match_bonds)
                m_version = int(c_entry.get('match_version') or 0) + 1
                c_entry['match_version'] = m_version
                cm_data = {
                    'matchId': str(c_entry['match_id']),
                    'inquiryId': str(c_entry.get('inquiry_id') or ''),
                    'version': m_version,
                    'bonds': match_bonds,
                }
                ev_seq = int(ledger.setdefault('counters', {}).get('event', 0)) + 1
                ledger['counters']['event'] = ev_seq
                mq_items.append(_make_repo_mq_envelope_item(
                    topic=topics['collateral_match'],
                    route='repo_collateral_match',
                    event_type='collateral.match.created' if is_new_match else 'collateral.match.updated',
                    session_id=session_id,
                    session_epoch=session_epoch,
                    message_id=wire_msg_id,
                    reply_to_message_id=wire_reply_id,
                    send_time_iso=send_time_iso,
                    send_time_ms=send_time_ms,
                    date_tag=date_tag,
                    sub_key=f"cm-{c_idx}-{c_entry['match_id']}",
                    data=cm_data,
                    event_seq_hint=ev_seq,
                    id_scope=id_scope,
                ))

        # 3b. 若包含可押结论或折扣 -> 写验券 Topic `huaxia.repo.collateral.verify`
        if has_any_verify_conclusion and c_entry.get('last_verify_snap') != verify_bonds:
            if not c_entry.get('match_id'):
                c_entry['match_id'] = _alloc_prefixed_id(ledger, 'collateral_match', 'CM', date_tag)
            is_new_verify = not bool(c_entry.get('verify_id'))
            if is_new_verify:
                c_entry['verify_id'] = _alloc_prefixed_id(ledger, 'collateral_verify', 'CV', date_tag)
            c_entry['last_verify_snap'] = copy.deepcopy(verify_bonds)
            v_version = int(c_entry.get('verify_version') or 0) + 1
            c_entry['verify_version'] = v_version
            cv_data = {
                'verifyId': str(c_entry['verify_id']),
                'matchId': str(c_entry['match_id']),
                'inquiryId': str(c_entry.get('inquiry_id') or ''),
                'version': v_version,
                'bonds': verify_bonds,
            }
            ev_seq = int(ledger.setdefault('counters', {}).get('event', 0)) + 1
            ledger['counters']['event'] = ev_seq
            mq_items.append(_make_repo_mq_envelope_item(
                topic=topics['collateral_verify'],
                route='repo_collateral_verify',
                event_type='collateral.verify.created' if is_new_verify else 'collateral.verify.updated',
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=wire_msg_id,
                reply_to_message_id=wire_reply_id,
                send_time_iso=send_time_iso,
                send_time_ms=send_time_ms,
                date_tag=date_tag,
                sub_key=f"cv-{c_idx}-{c_entry['verify_id']}",
                data=cv_data,
                event_seq_hint=ev_seq,
                id_scope=id_scope,
            ))

    return mq_items


def build_repo_raw_message_mq_item(
    raw_input: dict[str, Any],
    *,
    session_id: str,
    session_epoch: str = '',
    message_seq_default: int = 1,
    topic_message: str | None = None,
) -> dict[str, Any] | None:
    """构造采集端原始消息与消息引用 Kafka 报文（Topic: `huaxia.repo.message`，`eventType: message.created`）。

    严格执行《说明及计划》第 45、266-312 行：
    1. 心跳 (`meta_event` / `heartbeat`)、通知 (`notice`)、请求 (`request`) 不下发（返回 `None`）；
    2. 字段严格对齐采集端 `POST /v1/messages`（`post_type`, `message_type`, `self_id`, `message_id`, `message_seq`,
       `time`, `user_id`, `sender`, `message`）；
    3. 引用用消息段 `reply`（`data.id`, `data.text`, `data.time`, `data.user_id`），无引用时不出现 `reply` 段，外层 `replyToMessageId=""`；
    4. 附件段（`image`/`record`/`video`/`file`）只保留 `file_id`，剔除 `data_base64`/`bytes`/`url` 等文件字节内容；
    5. 没有解析出业务对象的对话消息同样下发。
    """
    if not isinstance(raw_input, dict):
        return None

    raw_post_type = str(raw_input.get('post_type') or '').strip().lower()
    if raw_post_type in _NON_MESSAGE_POST_TYPES:
        return None

    direction = str(raw_input.get('message_direction') or '').strip().lower()
    if raw_post_type in ('message', 'message_sent'):
        post_type = raw_post_type
        is_sent = (post_type == 'message_sent')
    else:
        is_sent = (direction != 'received')
        post_type = 'message_sent' if is_sent else 'message'

    raw_mtype = str(raw_input.get('message_type') or raw_input.get('conversation_type') or 'private').strip().lower()
    message_type = 'group' if raw_mtype == 'group' else 'private'

    self_id = str(raw_input.get('self_id') or raw_input.get('source_account_id') or raw_input.get('our_party') or raw_input.get('our_trader_name') or '').strip()
    msg_id = str(raw_input.get('message_id') or '').strip()
    if not msg_id:
        return None

    raw_seq = raw_input.get('message_seq') if raw_input.get('message_seq') is not None else raw_input.get('source_sequence')
    msg_seq = int(raw_seq) if isinstance(raw_seq, int) and not isinstance(raw_seq, bool) else int(message_seq_default)

    raw_time = raw_input.get('time') if raw_input.get('time') is not None else (
        raw_input.get('message_time') if raw_input.get('message_time') is not None else raw_input.get('sendTime')
    )
    raw_st_ms = raw_input.get('send_time_ms')
    # 支持采集端传 Unix 秒级整数 time (如 1765330211) 或毫秒或 ISO-8601
    if isinstance(raw_time, (int, float)) and not isinstance(raw_time, bool):
        ts_num = int(raw_time)
        send_time_ms = ts_num * 1000 if 0 < ts_num < 10_000_000_000 else ts_num
    else:
        send_time_ms = format_epoch_ms(raw_st_ms if raw_st_ms is not None else raw_time)
    time_iso = format_iso8601_cn(raw_time if isinstance(raw_time, str) else None, fallback_ms=send_time_ms)
    date_tag = format_trade_date_yyyymmdd(send_time_ms) or datetime.now(_CN_TZ).strftime('%Y%m%d')

    user_id = str(
        raw_input.get('user_id')
        or raw_input.get('sender_id')
        or (self_id if is_sent else (raw_input.get('counterparty') or raw_input.get('counterparty_name') or ''))
    ).strip()

    sender_in = raw_input.get('sender')
    if isinstance(sender_in, dict):
        sender_obj: dict[str, Any] = {'user_id': str(sender_in.get('user_id') or user_id)}
        if sender_in.get('nickname') is not None:
            sender_obj['nickname'] = str(sender_in.get('nickname') or '')
        if sender_in.get('card') is not None:
            sender_obj['card'] = str(sender_in.get('card') or '')
        if 'nickname' not in sender_obj and 'card' not in sender_obj:
            sender_obj['nickname'] = str(raw_input.get('sender_name') or user_id)
    else:
        nick = str(
            raw_input.get('sender_name')
            or (raw_input.get('our_party') or raw_input.get('our_trader_name') if is_sent else (raw_input.get('counterparty') or raw_input.get('counterparty_name')))
            or user_id
        ).strip()
        sender_obj = {'user_id': user_id, 'nickname': nick}

    segments_out: list[dict[str, Any]] = []
    reply_to_id = ''

    # 1) 若输入已是 OneBot `message` 消息段数组，清洗附件仅留 `file_id` 并提取 `reply`
    raw_segs = raw_input.get('message')
    if isinstance(raw_segs, list):
        for seg in raw_segs:
            if not isinstance(seg, dict):
                continue
            stype = str(seg.get('type') or '').strip().lower()
            sdata = seg.get('data') if isinstance(seg.get('data'), dict) else {}
            if stype == 'reply':
                rid = str(sdata.get('id') or '').strip()
                if rid:
                    reply_to_id = rid
                    r_time_raw = sdata.get('time')
                    r_time_str = (
                        format_iso8601_cn(r_time_raw)
                        if r_time_raw not in (None, '')
                        else ''
                    )
                    segments_out.append({
                        'type': 'reply',
                        'data': {
                            'id': rid,
                            'text': str(sdata.get('text') or ''),
                            'time': r_time_str,
                            'user_id': str(sdata.get('user_id') or ''),
                        },
                    })
            elif stype == 'text':
                segments_out.append({
                    'type': 'text',
                    'data': {'text': str(sdata.get('text') or '')},
                })
            elif stype in ('image', 'record', 'video', 'file'):
                fid = str(sdata.get('file_id') or sdata.get('id') or sdata.get('sha256') or sdata.get('file') or '').strip()
                # 严禁保留 base64:// 或原始字节
                if fid.startswith('base64://'):
                    fid = 'attachment-' + hashlib.sha256(fid.encode('utf-8')).hexdigest()[:16]
                segments_out.append({
                    'type': stype,
                    'data': {'file_id': fid},
                })
    else:
        # 2) 从企点 `reply_reference` / `reply_to_message_id` + `raw_text` + `original_images` 归一化构造标准段数组
        ref_obj = raw_input.get('reply_reference') if isinstance(raw_input.get('reply_reference'), dict) else {}
        nat_ref = ref_obj.get('native_reference') if isinstance(ref_obj.get('native_reference'), dict) else {}
        rid = str(raw_input.get('reply_to_message_id') or raw_input.get('replyToMessageId') or ref_obj.get('message_id') or '').strip()
        if rid:
            reply_to_id = rid
            r_time_val = ref_obj.get('message_time') or ref_obj.get('time') or nat_ref.get('time')
            if isinstance(r_time_val, (int, float)) and not isinstance(r_time_val, bool) and r_time_val > 0:
                r_ms = int(r_time_val) * 1000 if int(r_time_val) < 10_000_000_000 else int(r_time_val)
                r_time_iso = format_iso8601_cn(None, fallback_ms=r_ms)
            elif isinstance(r_time_val, str) and r_time_val.strip():
                r_time_iso = format_iso8601_cn(r_time_val)
            else:
                r_time_iso = ''
            r_uid = str(ref_obj.get('sender_id') or ref_obj.get('user_id') or nat_ref.get('sender_uin') or '')
            segments_out.append({
                'type': 'reply',
                'data': {
                    'id': rid,
                    'text': str(ref_obj.get('text') or ref_obj.get('raw_text') or ''),
                    'time': r_time_iso,
                    'user_id': r_uid,
                },
            })

        txt_body = str(raw_input.get('raw_text') if raw_input.get('raw_text') is not None else (raw_segs if isinstance(raw_segs, str) else ''))
        if txt_body or not raw_input.get('original_images'):
            segments_out.append({
                'type': 'text',
                'data': {'text': txt_body},
            })

        for idx_im, im in enumerate(raw_input.get('original_images') or []):
            if not isinstance(im, dict):
                continue
            fid = str(im.get('file_id') or im.get('image_id') or im.get('sha256') or im.get('filename') or f'{msg_id}-img-{idx_im + 1}').strip()
            segments_out.append({
                'type': 'image',
                'data': {'file_id': fid},
            })

    msg_data: dict[str, Any] = {
        'post_type': post_type,
        'message_type': message_type,
        'self_id': self_id,
        'message_id': msg_id,
        'message_seq': msg_seq,
        'time': time_iso,
        'user_id': user_id,
        'sender': sender_obj,
        'message': segments_out,
    }
    if message_type == 'group' and raw_input.get('group_id') is not None:
        msg_data['group_id'] = str(raw_input.get('group_id') or '')

    topic = (topic_message or get_configured_repo_topics()['message']).strip()
    return _make_repo_mq_envelope_item(
        topic=topic,
        route='repo_raw_message',
        event_type='message.created',
        session_id=session_id,
        session_epoch=session_epoch,
        message_id=msg_id,
        reply_to_message_id=reply_to_id,
        send_time_iso=time_iso,
        send_time_ms=send_time_ms,
        date_tag=date_tag,
        sub_key=f'rawmsg-{msg_id}',
        data=msg_data,
        event_seq_hint=max(1, msg_seq),
    )
