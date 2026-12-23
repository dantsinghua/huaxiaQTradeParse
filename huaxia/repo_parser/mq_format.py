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

from huaxia.bond_identity import (
    bond_code_display, bond_code_parts, bond_hit_matches, bound_bond_entity, resolve_bond_identity,
)
from huaxia.bond_parser.extractors import format_epoch_ms, format_trade_date_yyyymmdd
from huaxia.context_amendments import am_reference
from huaxia.context_collateral import cc_positions
from huaxia.context_engine import validate_deal_condition_rule
from huaxia.guard import discount_to_ratio
from huaxia.im_protocol import parse_cq_string, parse_time_ms
from huaxia.money_brokers import BROKERS, broker_label_id
from huaxia.mq_publisher import resolve_repo_deal_topic
from huaxia.repo_parser.collateral_binding import (
    INQUIRY_INACTIVE, checked_collateral_inquiry, collateral_warnings, explicit_bond_result,
    is_collateral_action, mark_inquiry_review,
)
from huaxia.repo_parser.fuzzy_enrichment import _lookup_persisted_bond, account_binding
from huaxia.identity import counterparty_org_text, message_counterparty_org, slot_entity_matches
from huaxia.repo_parser.targets import _reference_ids, money_effect_blocked, pending_amendment, source_quote_id
from huaxia.workflow_wire import money_deal_has_proof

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


def _persisted_account_entity(state: dict[str, Any], role: str, raw_name: str) -> dict[str, Any] | None:
    raw_clean = str(raw_name or '').strip()
    if not raw_clean or not isinstance(state, dict):
        return None
    persisted = state.get('resolved_entities')
    if not isinstance(persisted, dict):
        return None
    accounts = persisted.get('accounts')
    if not isinstance(accounts, dict):
        return None
    ent = accounts.get(f'{role}|{raw_clean}')
    if slot_entity_matches(role, ent) and ent.get('match_status') != 'ambiguous':
        return ent
    return None


def _carry_forward_aligned_entity(
    raw_val: str,
    std_val: str,
    pk_val: str,
    prev_snap: dict[str, Any],
    prev_raw: str,
    name_key: str,
    pk_key: str,
    *,
    cleared: bool = False,
) -> tuple[str, str]:
    """跨轮未改原名且本轮未命中 ES（如「成交」短答）时沿用前快照的标准名与主键，防止误清空或误升版。"""
    if cleared:
        return std_val, pk_val
    prev_name = str(prev_snap.get(name_key) or '').strip()
    prev_pk = str(prev_snap.get(pk_key) or '').strip()
    if not std_val and prev_name:
        return prev_name, prev_pk
    raw_clean = str(raw_val or '').strip()
    if not pk_val and prev_pk and raw_clean and raw_clean in (str(prev_raw or '').strip(), prev_name):
        return prev_name or std_val, prev_pk
    return std_val, pk_val


def _carry_forward_collateral_bond(
    raw_bcode: str,
    raw_bmkt: str,
    raw_bname: str,
    comb_code: str,
    std_bcode: str,
    std_bname: str,
    b_pk: str,
    prev_match_bonds: list[dict[str, Any]],
    prev_raw_bonds: list[list[str]],
    bond_row: dict[str, Any],
) -> tuple[str, str, str]:
    """验券短答（如「都通过」）缺少本轮 ES 命中时，按唯一原券映射保留标准市场后缀与 bondId。"""
    if (b_pk and '.' in std_bcode) or not prev_match_bonds:
        return std_bcode, std_bname, b_pk
    matched_idx: list[int] = []
    if len(prev_raw_bonds) == len(prev_match_bonds):
        target_raw = [raw_bcode, raw_bmkt, raw_bname]
        matched_idx = [i for i, rb in enumerate(prev_raw_bonds) if rb == target_raw]
    if len(matched_idx) != 1:
        prev_views = [
            {'bond_code': pb.get('bondCode'), 'bond_name_raw': pb.get('bondName'), 'face_amount_wan': pb.get('faceAmountWan')}
            for pb in prev_match_bonds
        ]
        matched_idx = cc_positions(prev_views, bond_row)
    if len(matched_idx) != 1 and raw_bcode:
        digits, mkt = bond_code_parts(raw_bcode, raw_bmkt)
        by_code = []
        for i, pb in enumerate(prev_match_bonds):
            p_digits, p_mkt = bond_code_parts(pb.get('bondCode'))
            if digits and p_digits == digits and (not mkt or not p_mkt or p_mkt == mkt):
                by_code.append(i)
        if len(by_code) == 1:
            matched_idx = by_code
    if len(matched_idx) != 1:
        return std_bcode, std_bname, b_pk
    prev_b = prev_match_bonds[matched_idx[0]]
    p_code = str(prev_b.get('bondCode') or '').strip()
    p_name = str(prev_b.get('bondName') or '').strip()
    p_id = str(prev_b.get('bondId') or '').strip()
    if not b_pk and p_id:
        b_pk = p_id
    if '.' not in std_bcode and p_code and _bond_code_consistent(comb_code, {'code': p_code}):
        std_bcode = p_code
    if p_name and (not std_bname or (b_pk and p_id == b_pk)):
        std_bname = p_name
    return std_bcode, std_bname, b_pk


def _resolve_entity_alignment(
    raw_name: str,
    slot_entity: dict[str, Any] | None,
    fuzzy_service: Any | None,
    preferred_types: tuple[str, ...],
    *,
    align_cache: dict[tuple[str, tuple[str, ...]], tuple[str, str, str]] | None = None,
) -> tuple[str, str, str]:
    """返回 `(对齐后标准名称, 业务库主键 primary_key, 标准代码 code)`。"""
    raw_clean = str(raw_name or '').strip()
    if preferred_types not in (('plan',), ('org',), ('institution',)):
        return raw_clean, '', ''
    role = 'our_account' if preferred_types == ('plan',) else 'counterparty_institution'
    ent = slot_entity if slot_entity_matches(role, slot_entity) and slot_entity.get('match_status') != 'ambiguous' else None
    cache_key = (raw_clean, tuple(preferred_types))
    if ent is None and align_cache is not None and cache_key in align_cache:
        return align_cache[cache_key]
    if ent is None and raw_clean and fuzzy_service is not None and hasattr(fuzzy_service, 'lookup_best_entity'):
        try:
            cand = fuzzy_service.lookup_best_entity(raw_clean, preferred_types)
            if slot_entity_matches(role, cand) and cand.get('match_status') != 'ambiguous' and float(cand.get('score') or 0.0) >= 0.80:
                ent = cand
        except Exception:  # noqa: BLE001
            ent = None
    if isinstance(ent, dict) and ent.get('match_status') != 'ambiguous':
        std_name = _entity_standard_name(ent, raw_clean)
        pk = _entity_primary_key(ent)
        code = str(ent.get('code') or '').strip()
        ans = (std_name, pk, code)
    else:
        ans = (raw_clean, '', '')
    if align_cache is not None and raw_clean:
        align_cache[cache_key] = ans
    return ans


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
    mode = (validate_deal_condition_rule(rule_mode)
            or validate_deal_condition_rule(os.environ.get('REPO_DEAL_CONDITION_RULE')) or 'confirmed_or_oral')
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
    """报文落券前核对完整原券码，显式市场也必须一致。缺码时允许按简称补齐。"""
    code = str(raw_code or '').strip()
    if not re.fullmatch(r'[0-9]{6,12}(?:\.[A-Za-z]{2,4})?', code) or not isinstance(entity, dict):
        return True
    candidate = entity.get('code') or entity.get('bond_code') or entity.get('matched_value')
    return bond_hit_matches({'code': candidate}, code=code)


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
    if s in ('不通过', '不合格', '不可质押', '不可押', '不可以押', '不能押', '否', 'false', 'False'):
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
    if isinstance(ratio, (int, float)) and not isinstance(ratio, bool) and 0 <= ratio <= 1:
        return f'{float(ratio) * 100:g}'
    return ''


def _discount_value(bond: dict) -> float | None:
    """折扣比例只参与有效性和版本比较，发报仍用原有字符串格式。"""
    ratio = bond.get('discount_ratio')
    raw = bond.get('discount_raw')
    if raw not in ('', None):
        try:
            parsed = discount_to_ratio(raw)
        except ValueError:
            return None
        if ratio is not None and parsed != ratio:
            return None
        ratio = parsed
    if isinstance(ratio, (int, float)) and not isinstance(ratio, bool) and 0 <= ratio <= 1:
        return ratio
    return None


def _quote_conditions(quote: dict[str, Any]) -> dict[str, Any]:
    """分档条件只留在内部账本。单笔上下限不代表行情实际余额。"""
    fields = quote.get('fields') if isinstance(quote.get('fields'), dict) else {}
    return {key: value for key in ('min_ticket_wan', 'max_ticket_exclusive_wan', 'ticket_condition',
                                   'collateral_types', 'rating_requirement_raw')
            if (value := fields.get(key) or quote.get(key))}


def _unpriced_quote_id(inquiry, message, state, quotes_ledger):
    """尚未报量时只追溯开单消息明确引用的单笔限额行情，不据此承价。"""
    fields = inquiry.get('fields') or {}
    if (inquiry.get('inherited_price_invalid') or fields.get('amount_wan') is not None
            or inquiry.get('status') in ('cancelled', 'withdrawn')):
        return ''
    created = inquiry.get('created_message_id')
    opening = message if created == message.get('message_id') else (state.get('sources') or {}).get(created)
    if (not created or not opening or opening.get('message_id') != created
            or opening.get('source_text_complete') is False or opening.get('privacy_filtered')):
        return ''
    ref = extract_reply_to_message_id(opening)
    if not ref:
        return ''
    try:
        links, issue = _reference_ids(opening, state)
    except (KeyError, ValueError, AttributeError):
        # 旧快照缺少作用域或有效时间时无法核实引用，仍可输出未关联的询价。
        return ''
    if issue or len(links or []) != 1:
        return ''
    key = links[0]
    card = (state.get('business_quotes') or {}).get(key) or {}
    if (card.get('entity_type') != 'quote' or not card.get('active') or card.get('review_status') == 'needs_clarification'
            or opening.get('target_quote_id') not in (None, key)
            or inquiry.get('source_quote_id') not in (None, '', key, card.get('entity_id'))):
        return ''
    quote = next((q for q in state.get('quotes') or [] if q.get('quote_id') == card.get('entity_id')), None)
    conditions = _quote_conditions(quote or {})
    if (not quote or not any(k in conditions for k in ('min_ticket_wan', 'max_ticket_exclusive_wan', 'ticket_condition'))
            or quote.get('condition_evaluation_required')
            or quote.get('unresolved_quote_conditions') or quote.get('source_text_complete') is False
            or quote.get('status') in ('cancelled', 'withdrawn') or quote.get('superseded_by_quote_id')
            or quote.get('review_status') == 'needs_clarification'
            or quote.get('message_direction') == opening.get('message_direction')
            or (inquiry.get('counterparty_sender_id') and quote.get('message_direction') == 'received'
                and inquiry['counterparty_sender_id'] != quote.get('sender_id'))
            or any(not fields.get(k) or fields[k] != (quote.get('fields') or {}).get(k)
                   for k in ('tenor', 'funding_direction'))):
        return ''
    matched = [entry['quote_id'] for entry in quotes_ledger.values()
               if key in (entry.get('internal_quote_ids') or []) and ref in (entry.get('message_ids') or [])
               and (entry.get('last_snapshot') or {}).get('status') == 'active']
    return matched[0] if len(matched) == 1 else ''


def _turn_cleared_fields_by_entity(enriched_result: dict[str, Any]) -> dict[str, set[str]]:
    """收集本轮 changes / amendment_results 中显式清空的字段集合（按实体 ID 索引）。"""
    cleared: dict[str, set[str]] = {}
    for ch in (enriched_result.get('changes') or []):
        if not isinstance(ch, dict):
            continue
        eids = [
            str(ch[k]) for k in ('inquiry_id', 'quote_id', 'business_quote_id', 'target_id')
            if ch.get(k)
        ]
        if not eids:
            continue
        fields_cleared: set[str] = set(ch.get('clear_fields') or ()) | set(ch.get('cleared_fields') or ())
        rev = ch.get('revision') if isinstance(ch.get('revision'), dict) else {}
        cf_map = rev.get('changed_fields') if isinstance(rev.get('changed_fields'), dict) else ch.get('changed_fields')
        if isinstance(cf_map, dict):
            for fk, fv in cf_map.items():
                if isinstance(fv, dict) and 'new' in fv and fv.get('new') is None:
                    fields_cleared.add(str(fk))
        if fields_cleared:
            for eid in eids:
                cleared.setdefault(eid, set()).update(fields_cleared)
    for am in (enriched_result.get('amendment_results') or []):
        if not isinstance(am, dict) or am.get('status') not in (None, 'applied'):
            continue
        eids = [
            str(am[k]) for k in ('inquiry_id', 'quote_id', 'target_quote_id', 'entity_id')
            if am.get(k)
        ]
        if not eids:
            continue
        fields_cleared = set(am.get('clear_fields') or ()) | set(am.get('cleared_fields') or ())
        cf_map = am.get('changed_fields') if isinstance(am.get('changed_fields'), dict) else {}
        for fk, fv in cf_map.items():
            if isinstance(fv, dict) and 'new' in fv and fv.get('new') is None:
                fields_cleared.add(str(fk))
        if fields_cleared:
            for eid in eids:
                cleared.setdefault(eid, set()).update(fields_cleared)
    return cleared


def _resolve_repo_amount_rate(
    entity: dict[str, Any],
    fields: dict[str, Any],
    prev_snap: dict[str, Any] | None,
    *,
    tenor: str,
    turn_cleared: set[str] | None = None,
    invalid_price: bool = False,
    is_cancelled: bool = False,
) -> tuple[float | None, float | None]:
    """资金报价与询价共用的金额/利率继承与失效判断。

    - 本轮给出数值：采用本轮值；
    - 期限变更（prev_tenor 与 cur_tenor 均非空且不等）：禁止回填旧 amountWan 与 ratePct；
    - 字段被显式清空（clear_fields / cleared_fields / missing_fields / changed_fields->None / 本轮变更）：禁止回填该字段旧值；
    - 普通省略（期限未变且字段未失效）：继续沿用 prev_snap 已有值。
    """
    snap = prev_snap or {}
    prev_tenor = str(snap.get('tenor') or '').strip()
    cur_tenor = str(tenor or '').strip()
    tenor_changed = bool(prev_tenor and cur_tenor and cur_tenor != prev_tenor)
    invalidated: set[str] = (
        set(entity.get('clear_fields') or ())
        | set(entity.get('cleared_fields') or ())
        | set(entity.get('missing_fields') or ())
        | set(fields.get('clear_fields') or ())
        | set(fields.get('cleared_fields') or ())
        | set(fields.get('missing_fields') or ())
        | set(turn_cleared or ())
    )
    ent_cf = entity.get('changed_fields')
    if isinstance(ent_cf, dict):
        for fk, fv in ent_cf.items():
            if isinstance(fv, dict) and 'new' in fv and fv.get('new') is None:
                invalidated.add(str(fk))

    amt_raw = fields.get('amount_wan') if fields.get('amount_wan') is not None else entity.get('amount_wan')
    if isinstance(amt_raw, (int, float)) and not isinstance(amt_raw, bool):
        amt_val: float | None = float(amt_raw)
    elif tenor_changed or 'amount_wan' in invalidated:
        amt_val = None
    else:
        prev_amt = snap.get('amountWan')
        amt_val = float(prev_amt) if isinstance(prev_amt, (int, float)) and not isinstance(prev_amt, bool) else None

    rate_raw = fields.get('rate_pct') if fields.get('rate_pct') is not None else entity.get('rate_pct')
    if isinstance(rate_raw, (int, float)) and not isinstance(rate_raw, bool):
        rate_val: float | None = float(rate_raw)
    elif tenor_changed or 'rate_pct' in invalidated:
        rate_val = None
    else:
        prev_rate = snap.get('ratePct')
        rate_val = float(prev_rate) if isinstance(prev_rate, (int, float)) and not isinstance(prev_rate, bool) else None

    if invalid_price and not is_cancelled:
        rate_val = None
    return amt_val, rate_val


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
    workflow_authoritative: bool = False,
) -> list[dict[str, Any]]:
    """在 `repo_parser` 解析动作内，生成资金业务四路业务 Kafka 消息（`deal` / `quote` / `collateral.match` / `collateral.verify`），
    并将跨轮持久化的业务编号账本写入 `enriched_result['state']['_repo_mq_ledger']`。
    """
    del business_rows
    deal_condition_rule = (validate_deal_condition_rule(message.get('deal_condition_rule'))
                           or validate_deal_condition_rule(deal_condition_rule)
                           or validate_deal_condition_rule(os.environ.get('REPO_DEAL_CONDITION_RULE')))
    ack_res = (enriched_result.get('message_analysis') or {}).get('ack_resolution') or {}
    if money_effect_blocked(enriched_result) or ack_res.get('effect') in ('proposer_self_ack', 'target_held'):
        return []

    topics = {**get_configured_repo_topics(), **(topics_override or {})}
    state = enriched_result.setdefault('state', {}) if isinstance(enriched_result.get('state'), dict) else {}
    ledger = state.setdefault('_repo_mq_ledger', {
        'counters': {},
        'inquiries': {},   # internal_iid -> {inquiry_id, deal_id, trade_date, source_quote_id, last_snapshot}
        'quotes': {},      # QT 编号 -> 报价版本和当前档位；旧账的键仅作存储标识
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
    msg_dir = str(message.get('message_direction') or 'sent').strip().lower()
    cp_inst_default = message_counterparty_org(message)

    es_info = es_resolved or enriched_result.get('es_entity_recognitions') or {}
    bond_lookup = es_info.get('bond_lookup') or {}
    align_cache: dict[tuple[str, tuple[str, ...]], tuple[str, str, str]] = {}

    mq_items: list[dict[str, Any]] = []
    turn_cleared_map = _turn_cleared_fields_by_entity(enriched_result)

    # =========================================================================
    # 1. 资金行情 -> Topic: huaxia.repo.quote (quote.created / quote.updated / quote.cancelled)
    # =========================================================================
    quotes_ledger: dict[str, dict[str, Any]] = ledger.setdefault('quotes', {})
    raw_quotes = [q for q in (enriched_result.get('quote_results') or []) if isinstance(q, dict)]
    slots_used_in_message: set[str] = set()
    for q_idx, q in enumerate(raw_quotes):
        if pending_amendment(q, state):
            continue
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        q_dir = str(qf.get('funding_direction') or q.get('funding_direction') or '').strip()
        q_tenor = str(qf.get('tenor') or q.get('tenor') or ','.join(qf.get('tenor_options') or q.get('tenor_options') or [])).strip()
        q_status_raw = str(q.get('status') or 'active').strip().lower()
        q_status = 'cancelled' if q_status_raw in ('cancelled', 'withdrawn') else 'active'

        explicit_quote_party = str(qf.get('quote_party_raw') or q.get('quote_party_raw') or '').strip()
        raw_inst = explicit_quote_party or (cp_inst_default if msg_dir == 'received' else message.get('sender_org'))
        raw_inst = str(raw_inst or '').strip()
        broker = broker_label_id(raw_inst)
        if broker:
            inst_std, inst_pk = BROKERS[broker][0], ''
        elif not explicit_quote_party and msg_dir == 'sent':
            # 本方只使用机构列，不能将交易员姓名作为机构补入。
            inst_std, inst_pk = raw_inst, ''
        else:
            inst_slot = account_binding(es_info, 'counterparty_institution', raw_inst, allow_fuzzy=True) if msg_dir == 'received' else None
            inst_std, inst_pk, _ = _resolve_entity_alignment(
                raw_inst, inst_slot or None, fuzzy_service, ('org',), align_cache=align_cache
            )

        # QT 编号不随期限变化。只从最新快照查当前档位，旧账的期限键不参与匹配。
        # 同一档可以有多笔活跃行情，内部编号或明确引用优先。
        internal_ids = list(dict.fromkeys(str(q[k]) for k in ('quote_id', 'quote_snapshot_id', 'business_quote_id')
                                          if q.get(k)))
        parent_ids = {str(q[k]) for k in ('base_quote_id', 'replaces_quote_id') if q.get(k)}
        refs = parent_ids.union(internal_ids)
        keys = [key for key, meta in quotes_ledger.items()
                if refs.intersection(meta.get('internal_quote_ids') or ())]
        # 新档的回复关系只留在外层。重放、改价、撤销仍按内部编号或明确的原档编号匹配。
        independent = bool(internal_ids and q.get('independent_offer') is True)
        if not keys and (parent_ids or (independent and q_status == 'cancelled')):
            continue
        if not keys and not independent and reply_to_id:
            keys = [key for key, meta in quotes_ledger.items() if reply_to_id == meta.get('source_message_id')
                    or reply_to_id in (meta.get('message_ids') or [])]
        if len(keys) > 1:
            # 一条引用覆盖多档，不能按字典顺序选一笔。
            continue
        if not keys and not independent and (q_dir or q_tenor):
            candidates = []
            for key, meta in quotes_ledger.items():
                snap = meta.get('last_snapshot') or {}
                if (snap.get('status') != 'cancelled'
                        and (snap.get('institution') or '', meta.get('direction'), meta.get('tenor'))
                        == (inst_std or raw_inst, q_dir, q_tenor)):
                    candidates.append(key)
            if len(candidates) == 1:
                keys = candidates
            elif len(candidates) > 1 and (q_status == 'cancelled' or not internal_ids or reply_to_id):
                # 多档无唯一目标时，不撤单、不覆盖；有独立新编号的新报单可另开。
                continue
        slot_key = keys[0] if keys else None
        if slot_key in slots_used_in_message:
            # 同条消息的多行行情各建一笔，重复的内部编号不能再绑定到另一笔。
            if refs.intersection(quotes_ledger[slot_key].get('internal_quote_ids') or ()):
                continue
            slot_key = None

        existing_q = quotes_ledger.get(slot_key)
        is_new_q = existing_q is None
        prev_q_snap: dict[str, Any] = {}
        if is_new_q:
            qid = _alloc_prefixed_id(ledger, 'quote', 'QT', date_tag)
            slot_key = qid
            existing_q = {
                'quote_id': qid,
                'source_message_id': msg_id,
                'message_ids': [msg_id] if msg_id else [],
                'internal_quote_ids': internal_ids,
                'direction': q_dir,
                'tenor': q_tenor,
                'last_snapshot': None,
            }
            quotes_ledger[slot_key] = existing_q
        else:
            qid = str(existing_q['quote_id'])
            if slot_key != qid and qid not in quotes_ledger:
                # 旧版按期限保存的记录在首次命中时换成稳定键，不覆盖同档其他报价。
                quotes_ledger[qid] = quotes_ledger.pop(slot_key)
                slot_key = qid
            if msg_id and msg_id not in existing_q.setdefault('message_ids', []):
                existing_q['message_ids'].append(msg_id)
            known_ids = existing_q.setdefault('internal_quote_ids', [])
            known_ids.extend(ref for ref in internal_ids if ref not in known_ids)
            # 后一条消息未出现的字段保持此前已确定的值；期限改变或显式清空时禁止补回旧金额与旧利率
            prev_q_snap = existing_q.get('last_snapshot') or {}
            if not q_dir:
                q_dir = str(prev_q_snap.get('direction') or '')
            if not q_tenor:
                q_tenor = str(prev_q_snap.get('tenor') or '')
            if not inst_std:
                inst_std = str(prev_q_snap.get('institution') or '')
                inst_pk = str(prev_q_snap.get('institutionId') or '')
            else:
                inst_std, inst_pk = _carry_forward_aligned_entity(
                    raw_inst, inst_std, inst_pk, prev_q_snap,
                    str(existing_q.get('last_raw_institution') or ''),
                    'institution', 'institutionId',
                )

        slots_used_in_message.add(slot_key)
        if conditions := _quote_conditions(q):
            existing_q['conditions'] = copy.deepcopy(conditions)
        q_turn_cleared: set[str] = set()
        for q_ref in refs:
            q_turn_cleared.update(turn_cleared_map.get(q_ref, ()))
        q_amt, q_rate = _resolve_repo_amount_rate(
            q,
            qf,
            prev_q_snap if not is_new_q else None,
            tenor=q_tenor,
            turn_cleared=q_turn_cleared,
            is_cancelled=(q_status == 'cancelled'),
        )

        q_data: dict[str, Any] = {
            'quoteId': qid,
            'status': q_status,
            'direction': q_dir,
            'tenor': q_tenor,
            'amountWan': q_amt,
            'ratePct': q_rate,
            'institution': inst_std,
            'institutionId': inst_pk,
            'quotedAt': send_time_iso,
        }
        compare_snap = {k: v for k, v in q_data.items() if k != 'quotedAt'}
        if not is_new_q and existing_q.get('last_snapshot') == compare_snap:
            continue
        existing_q['last_snapshot'] = compare_snap
        existing_q['last_raw_institution'] = raw_inst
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
    authoritative = workflow_authoritative or enriched_result.get('deals_synced')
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
    raw_collaterals = [c for c in (enriched_result.get('collateral_results') or []) if isinstance(c, dict)]
    collateral_turn = any(c.get('source_message_id') == msg_id for c in raw_collaterals)

    for i_idx, (internal_iid, inq) in enumerate(merged_inqs_map.items()):
        if pending_amendment(inq, state) or internal_iid in (state.get('blocked_inquiries') or {}):
            continue
        inf = inq.get('fields') or {}
        rec_entry = inq_ledger.get(internal_iid)
        is_new_inq = rec_entry is None
        # 成交号对应已提交的成交版本。询价改动、主数据刷新和旧快照都不能重签一笔成交。
        committed = None
        if authoritative and (internal_iid in deal_by_iid or (rec_entry or {}).get('deal_id')):
            matching = [d for d in state_deals if d.get('inquiry_id') == internal_iid]
            if len(matching) != 1 or not matching[0].get('deal_id'):
                continue
            committed = matching[0]
            changed = [d for d in turn_deals if d.get('inquiry_id') == internal_iid]
            if (len(changed) != 1 or changed[0] != committed or not money_deal_has_proof(committed, msg_id)
                    or committed['version'] <= ((rec_entry or {}).get('committed_version') or 0)
                    or (rec_entry or {}).get('committed_id') not in (None, committed['deal_id'])):
                continue
            inf = committed.get('fields') or {}
            deal_by_iid[internal_iid] = committed
            inq = dict(inq, fields=inf, status=committed['status'])
        if (collateral_turn and ((rec_entry or {}).get('last_snapshot') or {}).get('status') == 'cancelled'
                and msg_id not in (inq.get('created_message_id'), inq.get('updated_message_id'))
                and not any(d.get('inquiry_id') == internal_iid and d.get('updated_message_id') == msg_id
                            for d in turn_deals)):
            # 旧会话副本随验券答复传回时，不能先把撤销账本重新写成已成交。
            continue
        invalid_price = (inf.get('rate_pct') is None and (inq.get('inherited_price_invalid') or
                         'QUOTE_CONDITIONS_UNMET' in (inq.get('issues') or [])))
        previous_deal = deal_by_iid.get(internal_iid) or {}
        if (invalid_price and (previous_deal.get('status') == 'confirmed' or (rec_entry or {}).get('deal_id'))
                and inq.get('status') != 'cancelled' and previous_deal.get('status') not in ('withdrawn', 'cancelled')):
            # 不能把这一轮不满足起量的新金额和旧成交利率合成一条已确认的更新。
            continue

        # 识别是否来源于会话内一条已有资金行情 (sourceQuoteId)
        src_quote_id = str(rec_entry.get('source_quote_id') or '') if rec_entry else ''
        origin = source_quote_id(inq)
        if invalid_price:
            src_quote_id = _unpriced_quote_id(inq, message, state, quotes_ledger)
            if rec_entry:
                rec_entry['source_quote_id'] = src_quote_id
        elif origin and quotes_ledger:
            linked_quotes = [meta['quote_id'] for meta in quotes_ledger.values()
                             if origin in (meta.get('internal_quote_ids') or [])]
            if len(linked_quotes) == 1:
                src_quote_id = linked_quotes[0]
                if rec_entry:
                    rec_entry['source_quote_id'] = src_quote_id
        elif (not workflow_authoritative and is_new_inq and not reply_to_id and not origin
              and not state.get('quotes') and not state.get('sources') and not state.get('conversation_id')
              and inf.get('funding_direction') and inf.get('tenor')):
            # 历史离线快照可能只有旧格式 QT，完全没有 q-、消息关联或状态作用域。
            # 仅在完整同方向同期限、价格相容且唯一时保留旧协议关联，绝不参与定价。
            legacy = [q['quote_id'] for q in quotes_ledger.values()
                      if 'internal_quote_ids' not in q and not q.get('independent_offer')
                      and q.get('source_message_id') and not q.get('conditions')
                      and (q.get('last_snapshot') or {}).get('status') == 'active'
                      and q.get('direction') == inf['funding_direction'] and q.get('tenor') == inf['tenor']
                      and (q.get('last_snapshot') or {}).get('ratePct') == inf.get('rate_pct')]
            if len(legacy) == 1:
                src_quote_id = legacy[0]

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
            raw_inq_status in ('cancelled', 'withdrawn')
            or (linked_deal is not None and str(linked_deal.get('status') or '') in ('withdrawn', 'cancelled'))
        )

        # 渐进补齐：与报价分支共用字段失效判定；期限变更或显式清空时绝不复活旧快照金额/利率
        prev_tenor = str(prev_snap.get('tenor') or '').strip()
        direction = str(inf.get('funding_direction') or prev_snap.get('direction') or '').strip()
        tenor = str(inf.get('tenor') or prev_tenor or '').strip()
        inq_turn_cleared: set[str] = set(turn_cleared_map.get(internal_iid, ()))
        if inq.get('business_quote_id'):
            inq_turn_cleared.update(turn_cleared_map.get(str(inq['business_quote_id']), ()))
        amt_val, rate_val = _resolve_repo_amount_rate(
            inq,
            inf,
            prev_snap,
            tenor=tenor,
            turn_cleared=inq_turn_cleared,
            invalid_price=invalid_price,
            is_cancelled=is_cancelled,
        )

        prev_raw_names = rec_entry.get('last_raw_names') if isinstance(rec_entry.get('last_raw_names'), dict) else {}

        our_prod_raw = str(inf.get('our_account_raw') or '').strip()
        our_slot = account_binding(es_info, 'our_account', our_prod_raw, allow_fuzzy=True) or _persisted_account_entity(state, 'our_account', our_prod_raw)
        our_prod_std, our_prod_pk, _ = _resolve_entity_alignment(
            our_prod_raw,
            our_slot or None,
            fuzzy_service,
            ('plan',),
            align_cache=align_cache,
        )
        our_prod_std, our_prod_pk = _carry_forward_aligned_entity(
            our_prod_raw, our_prod_std, our_prod_pk, prev_snap,
            str(prev_raw_names.get('ourProduct') or ''), 'ourProduct', 'ourProductId',
            cleared=('our_account_raw' in inq_turn_cleared or prev_raw_names.get('ourProductType') != 'plan'),
        )

        cp_prod_raw = str(inf.get('counterparty_account_raw') or '').strip()
        # 对手产品没有可核主数据。保留原始户名，不能复活前一版缓存的本方计划主键。
        cp_prod_std, cp_prod_pk = cp_prod_raw, ''

        cp_inst_raw = counterparty_org_text(inf) or (cp_inst_default if cp_inst_default != cp_prod_raw else '')
        if broker_label_id(cp_inst_raw):
            cp_inst_raw = ''
        cp_inst_slot = account_binding(es_info, 'counterparty_institution', cp_inst_raw, allow_fuzzy=True) or _persisted_account_entity(state, 'counterparty_institution', cp_inst_raw)
        cp_inst_std, cp_inst_pk, _ = _resolve_entity_alignment(
            cp_inst_raw,
            cp_inst_slot or None,
            fuzzy_service,
            ('org',),
            align_cache=align_cache,
        )
        cp_inst_std, cp_inst_pk = _carry_forward_aligned_entity(
            cp_inst_raw, cp_inst_std, cp_inst_pk, prev_snap,
            str(prev_raw_names.get('counterpartyInstitution') or ''), 'counterpartyInstitution', 'counterpartyInstitutionId',
            cleared=('counterparty_institution_raw' in inq_turn_cleared),
        )

        our_trader = str(inf.get('our_trader_raw') or prev_snap.get('ourTrader') or our_trader_default).strip()
        cp_trader = str(inf.get('counterparty_trader_raw') or prev_snap.get('counterpartyTrader') or '').strip()

        had_deal_before = bool(rec_entry.get('deal_id'))
        ack_res = (enriched_result.get('message_analysis') or {}).get('ack_resolution') or {}
        ack_suppressed = bool(
            isinstance(ack_res, dict) and ack_res.get('effect') != 'deal_confirmed' and (
                ack_res.get('kind') in ('proposal', 'amendment', 'modification')
                or ack_res.get('effect') in (
                    'proposal_applied', 'modification_applied', 'already_applied', 'proposer_self_ack', 'target_held',
                )
            )
        )
        # 正式流程或账本已同步（deals_synced=True）时严格尊重账本判定，禁止在账本未签单或修改确认应答时伪发 deal.created。
        if authoritative:
            deal_satisfied_now = bool(not is_cancelled and linked_deal and linked_deal.get('deal_id')
                                      and linked_deal.get('status') == 'confirmed')
        elif ack_suppressed:
            deal_satisfied_now = False
        else:
            deal_satisfied_now = (not is_cancelled) and evaluate_repo_deal_condition(
                inq, linked_deal, rule_mode=deal_condition_rule,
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

        if committed:
            rec_entry.update(committed_id=committed['deal_id'], committed_version=committed['version'])
        if not is_new_inq and rec_entry.get('last_snapshot') == d_payload:
            continue
        rec_entry['last_snapshot'] = copy.deepcopy(d_payload)
        rec_entry['last_raw_names'] = {
            'ourProduct': our_prod_raw,
            'ourProductType': 'plan' if our_prod_pk else '',
            'counterpartyProduct': cp_prod_raw,
            'counterpartyInstitution': cp_inst_raw,
        }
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

    # =========================================================================
    # 3. 对券 (`huaxia.repo.collateral.match`) 与 验券 (`huaxia.repo.collateral.verify`)
    # =========================================================================
    col_ledger: dict[str, dict[str, Any]] = ledger.setdefault('collaterals', {})
    committed_lists = {r['record_id']: r for r in state.get('collateral_records') or [] if r.get('record_id')}
    if raw_collaterals and (reply_to_id or message.get('reply_reference')) and am_reference(message)[2]:
        return mq_items
    for c_idx, c_rec in enumerate(raw_collaterals):
        # 历史来源中有该消息不等于本轮更新。引用回复也必须先锁定唯一原单。
        src_mids = list(c_rec.get('source_message_ids') or [])
        last_mid = c_rec.get('source_message_id') or (src_mids[-1] if src_mids else '')
        if (not msg_id or str(last_mid) != msg_id or not is_collateral_action(c_rec, message)
                or c_rec.get('kind') not in ('COLLATERAL_RESULT', 'COLLATERAL_REQUEST', 'BOND_LIST')):
            continue
        saved_record = committed_lists.get(c_rec.get('record_id')) or {}
        if authoritative and (c_rec.get('list_revision') or saved_record.get('list_revision')):
            if (not saved_record or saved_record.get('status') in ('withdrawn', 'cancelled')
                    or any(c_rec.get(k) != saved_record.get(k) for k in (
                        'record_id', 'source_message_id', 'list_revision', 'result_revision', 'kind', 'bond_items',
                        'inquiry_id', 'deal_id', 'request_sender_id', 'request_direction', 'list_changed'))):
                continue
        bond_items_in = [b for b in (c_rec.get('bond_items') or []) if isinstance(b, dict)]
        if not bond_items_in or len(bond_items_in) != len(c_rec.get('bond_items') or []):
            continue
        ref = c_rec.get('record_id') or f'collateral-{c_idx + 1}'
        rec_key = str(c_rec.get('record_id') or '')
        if not rec_key and reply_to_id:
            candidates = [key for key, entry in col_ledger.items()
                          if reply_to_id in (entry.get('message_ids') or [])]
            if len(candidates) > 1:
                continue
            if candidates:
                rec_key = candidates[0]
                if c_rec.get('kind') == 'COLLATERAL_RESULT':
                    # 无内部单号的旧快照还需逐券核对，不能单凭引用号给不相干的券写结论。
                    previous = [{'bond_code': b.get('bondCode'), 'bond_name_raw': b.get('bondName'),
                                 'face_amount_wan': b.get('faceAmountWan')}
                                for b in col_ledger[rec_key].get('last_match_snap') or []]
                    hits = [cc_positions(previous, b) for b in bond_items_in]
                    if any(len(p) != 1 for p in hits) or len({p[0] for p in hits}) != len(hits):
                        continue
        if not rec_key:
            rec_key = f'col-{msg_id}-{c_idx}'
        internal, issue = checked_collateral_inquiry(message, state, enriched_result, c_rec, record_key=rec_key)
        active_ext_inq_id = str((inq_ledger.get(internal) or {}).get('inquiry_id') or '')
        if issue or (internal and not active_ext_inq_id):
            mark_inquiry_review(enriched_result, message, c_rec, issue or INQUIRY_INACTIVE)
            continue
        if not c_rec.get('record_id') and reply_to_id and rec_key not in col_ledger and not internal:
            continue

        match_bonds: list[dict[str, Any]] = []
        raw_bond_tuples: list[list[str]] = []
        verify_bonds: list[dict[str, Any]] = []
        verify_values = []
        has_any_verify_conclusion = False
        prev_col_entry = col_ledger.get(rec_key) if isinstance(col_ledger.get(rec_key), dict) else {}
        prev_match_bonds = prev_col_entry.get('last_match_snap') if isinstance(prev_col_entry.get('last_match_snap'), list) else []
        prev_raw_bonds = prev_col_entry.get('last_raw_bonds') if isinstance(prev_col_entry.get('last_raw_bonds'), list) else []
        persisted_bonds = (
            (state.get('resolved_entities') or {}).get('bonds')
            if isinstance(state.get('resolved_entities'), dict)
            else None
        ) or {}
        # 只送名单的对券可保留主数据排名首选项，原风险仍随识别结果展示。
        # 既有券单的更新、验券结论和码名冲突均不得使用这个例外。
        listing = (c_rec.get('kind') in ('COLLATERAL_REQUEST', 'BOND_LIST') and not reply_to_id
                   and not col_ledger.get(rec_key) and not c_rec.get('operation')
                   and all(not b.get('eligibility') and b.get('discount_ratio') is None
                           and not b.get('discount_raw') for b in bond_items_in))

        for position, b in enumerate(bond_items_in, 1):
            target_ref = f'{ref}#{position}'
            flags = [f for f in es_info.get('risk_flags') or [] if f.get('target_ref') == target_ref]
            if listing and flags:
                chosen = bound_bond_entity(b, bond_lookup)
                if chosen:
                    flags = [f for f in flags if f.get('code') != 'BOND_MULTIPLE_MATCHES'
                             or not f.get('selected_code') or f['selected_code'] != chosen.get('code')]
            if flags and explicit_bond_result(c_rec, b, message):
                flags = [f for f in flags if f.get('code') != 'BOND_IDENTITY_UNRESOLVED']
            if collateral_warnings(c_rec, b, message, flags, target_ref):
                break
            raw_bcode = str(b.get('bond_code') or '').strip()
            raw_bmkt = str(b.get('market') or '').strip()
            raw_bname = str(b.get('bond_name_raw') or b.get('bond_name') or '').strip()
            comb_code = bond_code_display(raw_bcode, raw_bmkt)
            if not comb_code and not raw_bname:
                break
            b_ent = bound_bond_entity(b, bond_lookup)
            if b_ent is None and persisted_bonds:
                b_ent = _lookup_persisted_bond(b, persisted_bonds)
            if b_ent is None and 'bond_lookup' not in es_info:
                # 单独跑批构造报文时没有解析服务的逐券绑定。已有绑定时沿用其未命中或歧义结论。
                b_ent, risk = resolve_bond_identity(fuzzy_service, raw_bcode, raw_bmkt, raw_bname)
                if risk and not (listing and risk.get('code') == 'BOND_MULTIPLE_MATCHES' and b_ent):
                    break

            if isinstance(b_ent, dict) and b_ent.get('match_status') != 'ambiguous' and _bond_code_consistent(comb_code, b_ent):
                std_bcode = str(b_ent.get('code') or comb_code).strip()
                std_bname = _entity_standard_name(b_ent, raw_bname)
                b_pk = _entity_primary_key(b_ent)
            else:
                std_bcode = comb_code
                std_bname = raw_bname
                b_pk = ''
            std_bcode, std_bname, b_pk = _carry_forward_collateral_bond(
                raw_bcode, raw_bmkt, raw_bname, comb_code, std_bcode, std_bname, b_pk,
                prev_match_bonds, prev_raw_bonds, b,
            )

            face_raw = b.get('face_amount_wan')
            face_val = float(face_raw) if isinstance(face_raw, (int, float)) and not isinstance(face_raw, bool) else None
            elig_bool = _parse_collateral_eligibility(b.get('eligibility'))
            ratio = _discount_value(b)
            disc_str = _format_discount_str(b) if ratio is not None else ''
            if elig_bool is not None or ratio is not None:
                has_any_verify_conclusion = True

            raw_bond_tuples.append([raw_bcode, raw_bmkt, raw_bname])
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
            verify_values.append([std_bcode or std_bname, elig_bool, ratio])

        if len(match_bonds) != len(bond_items_in) or (
                c_rec.get('kind') == 'COLLATERAL_RESULT' and not has_any_verify_conclusion):
            continue
        c_entry = col_ledger.setdefault(rec_key, {
            'match_id': '', 'verify_id': '', 'inquiry_id': active_ext_inq_id,
            'message_ids': [], 'last_match_snap': None, 'last_verify_snap': None,
        })
        c_entry['inquiry_id'] = active_ext_inq_id
        if msg_id not in c_entry['message_ids']:
            c_entry['message_ids'].append(msg_id)

        # 3a. 若是新提交券单或券单面额/列表有增删变化 -> 写对券 Topic `huaxia.repo.collateral.match`
        list_changed = c_rec.get('list_changed', c_rec.get('kind') != 'COLLATERAL_RESULT')
        if not c_entry.get('match_id') or (list_changed and c_entry.get('last_match_snap') != match_bonds):
            is_new_match = not bool(c_entry.get('match_id'))
            if is_new_match:
                c_entry['match_id'] = _alloc_prefixed_id(ledger, 'collateral_match', 'CM', date_tag)
            c_entry['last_match_snap'] = copy.deepcopy(match_bonds)
            c_entry['last_raw_bonds'] = copy.deepcopy(raw_bond_tuples)
            m_version = int(c_entry.get('match_version') or 0) + 1
            c_entry['match_version'] = m_version
            cm_data = {
                'matchId': str(c_entry['match_id']),
                'inquiryId': active_ext_inq_id,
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
        changed = (c_entry['last_verify_values'] != verify_values if 'last_verify_values' in c_entry
                   else c_entry.get('last_verify_snap') != verify_bonds)
        # 换券、补券的整单仍带有其他券的历史结论。本轮仅变更名单时只发 CM。
        updating_list = list_changed and c_rec.get('kind') != 'COLLATERAL_RESULT' and c_entry.get('verify_id')
        if has_any_verify_conclusion and changed and not updating_list:
            is_new_verify = not bool(c_entry.get('verify_id'))
            if is_new_verify:
                c_entry['verify_id'] = _alloc_prefixed_id(ledger, 'collateral_verify', 'CV', date_tag)
            c_entry['last_verify_snap'] = copy.deepcopy(verify_bonds)
            c_entry['last_verify_values'] = verify_values
            v_version = int(c_entry.get('verify_version') or 0) + 1
            c_entry['verify_version'] = v_version
            cv_data = {
                'verifyId': str(c_entry['verify_id']),
                'matchId': str(c_entry['match_id']),
                'inquiryId': active_ext_inq_id,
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

    # 仍能被承价或修改的报价必须保留 QT。200 是历史缓存预算，不能淘汰活跃档位。
    if len(quotes_ledger) > 200:
        live_internal_ids: set[str] = set()
        cards = state.get('business_quotes') or {}
        if isinstance(cards, dict):
            live_internal_ids.update(str(k) for k, card in cards.items()
                                     if isinstance(card, dict) and card.get('active') is not False)
            cards = cards.values()
        for group in (state.get('quotes') or (), cards):
            for sq in group:
                if not isinstance(sq, dict) or sq.get('active') is False or sq.get('entity_type') == 'inquiry':
                    continue
                if sq.get('status') in ('cancelled', 'withdrawn') or sq.get('superseded_by_quote_id'):
                    continue
                for id_k in ('quote_id', 'quote_snapshot_id', 'base_quote_id', 'business_quote_id', 'entity_id'):
                    if sq.get(id_k):
                        live_internal_ids.add(str(sq[id_k]))
        live_internal_ids.update(str(i['source_quote_id']) for i in state.get('inquiries') or ()
                                 if isinstance(i, dict) and i.get('source_quote_id'))
        ordered_keys = list(quotes_ledger.keys())
        referenced = [
            k for k in ordered_keys
            if isinstance(quotes_ledger[k], dict)
            and live_internal_ids & set(str(x) for x in (quotes_ledger[k].get('internal_quote_ids') or []))
        ]
        keep_q = set(referenced)
        # 其次是最近的未撤行情，最后才是最近的已撤行情。
        active_first = sorted(
            reversed(ordered_keys),
            key=lambda k: ((quotes_ledger[k].get('last_snapshot') or {}).get('status') == 'cancelled'
                           if isinstance(quotes_ledger[k], dict) else True),
        )
        for k in active_first:
            if len(keep_q) >= 200:
                break
            keep_q.add(k)
        ledger['quotes'] = {k: v for k, v in quotes_ledger.items() if k in keep_q}
    if len(inq_ledger) > 200:
        active_i_keys = set(merged_inqs_map.keys())
        recent_i_keys = set(list(inq_ledger.keys())[-200:])
        keep_i = active_i_keys | recent_i_keys
        ledger['inquiries'] = {k: v for k, v in inq_ledger.items() if k in keep_i}
    if len(col_ledger) > 150:
        recent_c_keys = set(list(col_ledger.keys())[-150:])
        ledger['collaterals'] = {k: v for k, v in col_ledger.items() if k in recent_c_keys}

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
    # 与采集入口共用精度和时区口径，兼容旧调用传入的不带时区的本地时间。
    time_source = raw_st_ms if raw_st_ms is not None else raw_time
    try:
        send_time_ms = parse_time_ms(time_source)
    except ValueError:
        send_time_ms = format_epoch_ms(time_source)
    time_iso = format_iso8601_cn(None, fallback_ms=send_time_ms)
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
    if raw_segs is None:
        raw_segs = raw_input.get('raw_message')
    if isinstance(raw_segs, str) and ('[CQ:' in raw_segs or not raw_input.get('raw_text')):
        raw_segs = parse_cq_string(raw_segs)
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
                if fid.lower().startswith(('base64://', 'data:', 'http://', 'https://')):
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
                r_ms = format_epoch_ms(r_time_val)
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
