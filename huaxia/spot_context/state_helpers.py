"""现券上下文引擎：状态初始化、焦点与日期、债券锚点、基础询价/成交/方向查询。"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import copy
import hashlib
import json
import math
import re
import unicodedata

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        BANK_SHORT_ALIASES, BOND_CODE_FULL_RE, BOND_STRUCTURED_NAME_PAT, COUNTER_MARKET_FIELDS,
        GENERIC_BOND_STEMS, NEW_BOND_NAME_RE, NEW_BOND_NAME_STOPWORDS, PLACEHOLDER_NOISE_RE,
        _CP_ENTITY_SUBSIDIARY_TAGS, _GENERIC_CP_TYPE_WORDS, _NAMED_TRADE_PARTY, _OFFER_PRICE_KEYS,
        _SPOT_IDLE_HOURS, _TICKET_INST_EXTRACT_RE, _as_profile, _bond_identity_conflict, _bond_name_extension,
        _bond_name_matches, _matches_anchor, _parse_beijing_date, _strip_external_lookalikes,
        _ticket_party_matches, classify_bond_category, classify_institution_tier, extract_identity_profile,
        has_explicit_own_institution_evidence, is_own_bot_name, is_own_bot_uin, is_own_trader_name,
        is_own_trader_uin, norm_spot_text, parse_deal_tickets, parse_market_quotes, resolve_sender_party,
        restore_workflow_object, split_code_market, strip_broker_decor,
    )

def _inquiry_has_deal(state: dict, inq: dict | None) -> bool:
    if not inq:
        return False
    iid = inq.get('inquiry_id')
    return any(
        d.get('inquiry_id') == iid and d.get('status') in ('confirmed', 'matched')
        for d in state.get('deals', [])
    )


def _inquiry_by_id(state: dict, inquiry_id: str | None) -> dict | None:
    if not inquiry_id:
        return None
    for inq in reversed(state.get('inquiries') or []):
        if inq.get('inquiry_id') == inquiry_id and inq.get('status') not in ('cancelled', 'expired'):
            return inq
    return None


def _ledger_inquiry(state, inquiry_id):
    """仅供已定位成交核量。过期询价仍是原成交的父单，不再是当日询价候选。"""
    if not inquiry_id:
        return None
    return next((q for q in reversed(state.get('inquiries') or ())
                 if q['inquiry_id'] == inquiry_id and q.get('status') not in ('cancelled', 'withdrawn')),
                (state.get('booked_inquiries') or {}).get(inquiry_id))


def _restore_booked_inquiry(state, inquiry_id):
    """仅在已确定原成交时恢复归档的核量记录，不恢复过期询价的协商状态。"""
    archived = state.get('booked_inquiries') or {}
    if inquiry_id not in archived:
        return _ledger_inquiry(state, inquiry_id)
    row = archived.pop(inquiry_id)
    state['inquiries'].append(row)
    return row


def _deal_for_inquiry(state: dict, inq: dict | None) -> dict | None:
    """只允许通过唯一的询价关联找到成交。多笔分配须另有明确引用。"""
    if not inq:
        return None
    iid = inq.get('inquiry_id')
    matches = [d for d in _live_deals(state) if iid and d.get('inquiry_id') == iid]
    return matches[0] if len(matches) == 1 else None


def _locked_inquiry_for_bond(state: dict, bkey: str | None) -> dict | None:
    if not bkey or bkey == 'UNKNOWN':
        return None
    for inq in reversed(state.get('inquiries') or []):
        if inq.get('status') in ('cancelled', 'expired'):
            continue
        fields = inq.get('fields') or {}
        if _bond_key(fields.get('bond_code'), fields.get('bond_name')) != bkey:
            continue
        if inq.get('deal_locked') or _inquiry_has_deal(state, inq):
            return inq
    return None


def _num_close(left: object, right: object, tol: float = 1e-6) -> bool:
    if left is None or right is None:
        return False
    try:
        return abs(float(left) - float(right)) <= tol
    except (TypeError, ValueError):
        return False


def _stated_bond_matches_deal(deal_fields: dict, new_code: str | None, new_name: str | None) -> bool:
    """句子没另点一只券，就仍是这笔成交的券。另点了券就必须和成交券一致。"""
    if not new_code and not new_name:
        return True
    return _deal_bond_same(deal_fields, {'bond_code': new_code, 'bond_name': new_name})


def _stated_price_matches_deal(
    deal_fields: dict,
    yield_pct: float | None,
    net_price: float | None,
    full_price: float | None,
) -> bool:
    """没报新价格，视为还是这笔成交价。报了价格就必须和成交价一致，不能借改量把价格一起改掉。"""
    if yield_pct is None and net_price is None and full_price is None:
        return True
    if yield_pct is not None and not _num_close(yield_pct, deal_fields.get('yield_pct')):
        return False
    if net_price is not None and not _num_close(net_price, deal_fields.get('net_price')):
        return False
    if full_price is not None and not _num_close(full_price, deal_fields.get('full_price')):
        return False
    return True


def _remember_new_deal(state: dict, deal: dict) -> None:
    """成交单一旦生成就钉住出生快照。本轮后续询价不能再改它的量价。"""
    deal_id = deal.get('deal_id')
    if not deal_id:
        return
    source = (state.get('sources') or {}).get(str(deal.get('source_message_id'))) or {}
    # 无时间的导入也有会话日桶；不能仅因当前行缺失时间而让真实成交退出去重窗口。
    deal.setdefault('trade_day', _business_date(source) if source.get('message_time') else state.get('business_date'))
    if source.get('message_time'):
        deal['trade_time'] = source['message_time']
    state.setdefault('_deal_born', {})[str(deal_id)] = copy.deepcopy(deal)


def _bond_mention_starts(line: str, state: dict) -> list[tuple[int, int]]:
    """返回一行内「不同债券」提及的跨度。

    - 只用完整券码与完整简称做识别（不用 2 字词干，避免「国开」「科城」这类发行人词干把一只券拆成两段）；
    - 同一只券的券码与简称（含已知锚点的全称子串）合并为一次提及；券码后紧跟简称也合并。
    """
    hits: list[tuple[int, int, str, str]] = []
    anchors = list((state.get('bond_anchors') or {}).values())
    occupied = [False] * len(line)

    def _claim(a: int, b: int, ident: str, kind: str) -> None:
        if a < 0 or b <= a or any(occupied[a:b]):
            return
        for i in range(a, b):
            occupied[i] = True
        hits.append((a, b, ident, kind))

    labels: list[tuple[str, str]] = []
    for anc in anchors:
        for lab in (anc.get('bond_name'), anc.get('bond_code')):
            if isinstance(lab, str) and len(lab.strip()) >= 4:
                labels.append((lab.strip(), anc['bond_key']))
    labels.sort(key=lambda x: -len(x[0]))
    for lab, ident in labels:
        start = 0
        while True:
            idx = line.find(lab, start)
            if idx < 0:
                break
            end = idx + len(lab)
            if not (lab.isdigit() and ((idx > 0 and line[idx - 1].isdigit()) or (end < len(line) and line[end].isdigit()))):
                _claim(idx, end, ident, 'code' if lab.isdigit() else 'name')
            start = end
    for cm in BOND_CODE_FULL_RE.finditer(line):
        code, _ = split_code_market(cm.group(0))
        _claim(cm.start(), cm.end(), _find_anchor_key(state, code, None) or f'CODE:{code}', 'code')
    for nm in _bond_name_matches(line, NEW_BOND_NAME_RE):
        cand = nm.group(0)
        if any(w in cand for w in NEW_BOND_NAME_STOPWORDS):
            continue
        _claim(nm.start(), nm.end(), _find_anchor_key(state, None, cand) or f'NAME:{cand}', 'name')
    if not hits:
        return []
    hits.sort()
    merged: list[list] = []
    for a, b, ident, kind in hits:
        # 同一只券，或「券码 + 紧随简称」（一码一名、中间只有空白/括号）才合并为一次提及
        if merged and (
            ident == merged[-1][2]
            or (kind != merged[-1][3] and merged[-1][3] != 'pair' and re.fullmatch(r'[\s()（）]*', line[merged[-1][1]:a] or ''))
        ):
            merged[-1][1] = max(merged[-1][1], b)
            merged[-1][3] = 'pair'
            continue
        merged.append([a, b, ident, kind])
    return [(m[0], m[1]) for m in merged]


def _enrich_inquiry_bid_ofr_highlight(inq: dict) -> dict:
    """标准化询价单的双边盘口展示槽位与我方询价方向目标高亮标识。
    例如：我要收券（our_direction='bid'），我实际 bid 2.55，询对手 ofr 2.60 ->
         bid_yield_pct=2.55, ofr_yield_pct=2.60, highlighted_target_side='ofr', highlighted_target_yield_pct=2.60。
    此函数只映射已有方向和价量。新询价无任何方向证据时由归约器记录默认买入。
    """
    f = inq.get('fields')
    if not isinstance(f, dict):
        return inq
    our_dir = f.get('our_direction')
    if our_dir not in ('bid', 'ofr'):
        f['our_direction'] = None
        f['our_direction_cn'] = None
        f.setdefault('bid_yield_pct', None)
        f.setdefault('bid_volume_wan', None)
        f.setdefault('ofr_yield_pct', None)
        f.setdefault('ofr_volume_wan', None)
        f.setdefault('highlighted_target_side', None)
        f.setdefault('highlighted_target_yield_pct', None)
        for k in COUNTER_MARKET_FIELDS:
            f.setdefault(k, None)
        return inq
    f['our_direction'] = our_dir
    f['our_direction_cn'] = '买入(收券/Bid)' if our_dir == 'bid' else '卖出(出券/Ofr)'
    our_y = f.get('yield_pct')
    our_v = f.get('volume_wan')
    cnt_y = f.get('counter_yield_pct')
    cnt_v = f.get('counter_volume_wan')
    if our_dir == 'bid':
        f['bid_yield_pct'] = our_y
        f['bid_volume_wan'] = our_v
        f['ofr_yield_pct'] = cnt_y
        f['ofr_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'ofr'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    else:
        f['ofr_yield_pct'] = our_y
        f['ofr_volume_wan'] = our_v
        f['bid_yield_pct'] = cnt_y
        f['bid_volume_wan'] = cnt_v
        f['highlighted_target_side'] = 'bid'
        f['highlighted_target_yield_pct'] = cnt_y if cnt_y is not None else our_y
    for k in COUNTER_MARKET_FIELDS:
        f.setdefault(k, None)
    return inq


def _stamp_counter_market(inq: dict, quote_entity: dict | None, state: dict | None = None) -> bool:
    """把对手最近一次行情（received 方向的 quote）的双边价量记到询价上。我方发的行情（K1）一律不记。"""
    if not isinstance(inq, dict) or not isinstance(quote_entity, dict):
        return False
    if quote_entity.get('message_direction') != 'received':
        return False
    qf = quote_entity.get('fields') or {}
    if (
        not qf.get('market_prices')
        and qf.get('bid_yield_pct') is None
        and qf.get('ofr_yield_pct') is None
        and qf.get('bid_volume_wan') is None
        and qf.get('ofr_volume_wan') is None
    ):
        return False
    f = inq.setdefault('fields', {})
    before = tuple(f.get(k) for k in COUNTER_MARKET_FIELDS)
    f['counter_market_bid_yield_pct'] = qf.get('bid_yield_pct')
    f['counter_market_bid_volume_wan'] = qf.get('bid_volume_wan')
    f['counter_market_ofr_yield_pct'] = qf.get('ofr_yield_pct')
    f['counter_market_ofr_volume_wan'] = qf.get('ofr_volume_wan')
    f['counter_market_quote_side'] = qf.get('quote_side')
    if qf.get('market_prices'):
        f['counter_market_prices'] = copy.deepcopy(qf['market_prices'])
    else:
        f.pop('counter_market_prices', None)
    f['counter_market_quote_id'] = quote_entity.get('quote_id')
    f['counter_market_source_message_id'] = quote_entity.get('updated_message_id') or quote_entity.get('source_message_id')
    src_rec = ((state or {}).get('sources') or {}).get(str(f['counter_market_source_message_id'] or '')) or {}
    f['counter_market_message_time'] = src_rec.get('message_time')
    f['counter_market_raw'] = str(quote_entity.get('evidence_text') or '')[:200] or None
    return before != tuple(f.get(k) for k in COUNTER_MARKET_FIELDS)


def _stamp_counter_market_from_anchor(state: dict, inq: dict, anchor: dict | None) -> bool:
    """新开询价时，若该券最近一次行情是对手发的，把那次盘口带到询价上（只留痕）。"""
    if not isinstance(anchor, dict) or anchor.get('book_source') != 'received':
        return False
    qid = anchor.get('last_quote_id')
    if not qid:
        return False
    q = next((x for x in reversed(state.get('quotes') or []) if x.get('quote_id') == qid), None)
    return _stamp_counter_market(inq, q, state)


def _business_date(message: dict) -> str:
    d = _parse_beijing_date(message.get('message_time'))
    return d.isoformat() if d is not None else '1970-01-01'


def _message_epoch_hours(message_time: str | int | float | None) -> float | None:
    if message_time is None or isinstance(message_time, bool):
        return None
    if isinstance(message_time, (int, float)):
        ts = float(message_time)
        if not math.isfinite(ts) or abs(ts) > 1e17:
            return None
        if abs(ts) >= 1e14:
            ts /= 1e6
        elif abs(ts) >= 1e11:
            ts /= 1e3
        return ts / 3600.0
    s = str(message_time).strip()
    if not s:
        return None
    if re.fullmatch(r'-?\d+(?:\.\d+)?', s):
        return _message_epoch_hours(float(s))
    s = re.sub(
        r'^(\d{4})[/\-](\d{1,2})[/\-](\d{1,2})',
        lambda m: f'{int(m.group(1)):04d}-{int(m.group(2)):02d}-{int(m.group(3)):02d}',
        s,
    )
    s = re.sub(
        r'^(\d{4}-\d{2}-\d{2})[T\s]+(\d{1,2}):(\d{1,2})(?::(\d{1,2}))?',
        lambda m: (
            f'{m.group(1)}T{int(m.group(2)):02d}:{int(m.group(3)):02d}'
            + (f':{int(m.group(4)):02d}' if m.group(4) is not None else '')
        ),
        s,
    )
    s = re.sub(r'[Zz]$', '+00:00', s)
    s = re.sub(r'([+-]\d{2})(\d{2})$', r'\1:\2', s)
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone(timedelta(hours=8)))
        return dt.timestamp() / 3600.0
    except (ValueError, OverflowError, OSError):
        return None


def _is_focus_closed(state: dict, inq: dict | None) -> bool:
    if not inq:
        return True
    return bool(
        inq.get('status') in ('filled', 'partial_filled', 'cancelled', 'expired')
        or inq.get('deal_locked')
        or _inquiry_has_deal(state, inq)
    )


def _pop_to_live(state: dict) -> str | None:
    by_id = {i['inquiry_id']: i for i in state.get('inquiries', [])}
    stack = state.setdefault('focus_inquiry_stack', [])
    while stack and (stack[-1] not in by_id or _is_focus_closed(state, by_id[stack[-1]])):
        stack.pop()
    return stack[-1] if stack else None


def _set_focus(state: dict, inq_id: str | None) -> None:
    """R8: 维护会话焦点栈；当置 None 或结案退栈时自动回切到上一只仍在谈的未结案询价。"""
    stack = [x for x in state.setdefault('focus_inquiry_stack', []) if x != inq_id]
    if inq_id:
        stack.append(inq_id)
    state['focus_inquiry_stack'] = stack[-12:]
    state['focus_inquiry_id'] = inq_id if inq_id else _pop_to_live(state)


def _expire_stale_inquiries(state: dict, current_message: dict, max_idle_hours: float = _SPOT_IDLE_HOURS) -> None:
    """按北京时间自然日隔离协商，跨日只保留券身份，日内仍使用空闲期限。"""
    now_h = _message_epoch_hours(current_message.get('message_time'))
    day = _business_date(current_message)
    prior_day = state.get('business_date')
    if prior_day in (None, '', '1970-01-01') and day > '1970-01-01':
        state['business_date'] = day
        focus = state.get('conversation_focus')
        if isinstance(focus, dict) and focus.get('business_date') in (None, '', '1970-01-01'):
            focus['business_date'] = day
        for inq in state.get('inquiries', []):
            if inq.get('business_date') in (None, '', '1970-01-01'):
                inq['business_date'] = day
        for deal in state.get('deals', []):
            if deal.get('trade_day') in (None, '', '1970-01-01'):
                deal['trade_day'] = day
        prior_day = day
    next_day = bool(prior_day and '1970-01-01' < prior_day < day)
    if next_day:
        state.pop('conversation_focus', None)
        for quote in state.get('quotes', []):
            if quote.get('status') == 'active':
                quote['status'] = 'expired'
        for key, anchor in state.get('bond_anchors', {}).items():
            state['bond_anchors'][key] = {field: anchor[field] for field in (
                'bond_key', 'bond_code', 'bond_name', 'market', 'category', 'aliases',
            ) if field in anchor}
            state['bond_anchors'][key]['historical_identity'] = True
        state.update(business_date=day, focus_quote_turn=0, focus_quote_id=None,
                     recent_batch_quote_ids=[], recent_batch_inquiry_ids=[], recent_directed_quote_ids=[])
    if now_h is None and not next_day:
        return
    for inq in state.get('inquiries', []):
        if inq.get('status') in ('cancelled', 'filled', 'expired'):
            continue
        last_h = inq.get('updated_epoch_hours')
        if next_day or (now_h is not None and isinstance(last_h, (int, float)) and (now_h - last_h) > max_idle_hours):
            inq['status'] = 'expired'
            if state.get('focus_inquiry_id') == inq.get('inquiry_id'):
                _set_focus(state, None)


def validate_spot_message(message: dict) -> None:
    if not isinstance(message, dict):
        raise ValueError('MESSAGE_OBJECT_REQUIRED')
    for k in ('message_id', 'conversation_id', 'raw_text'):
        if k not in message or message[k] is None:
            raise ValueError(f'MISSING_REQUIRED_FIELD:{k}')
    if message.get('message_direction') not in ('sent', 'received', None):
        raise ValueError('INVALID_MESSAGE_DIRECTION')


def initial_spot_state(message: dict) -> dict:
    return {
        'schema_version': 'spot-bond-context-1.0',
        'conversation_id': str(message['conversation_id']),
        'source_account_id': str(message.get('source_account_id') or 'huaxia-spot-default'),
        'business_date': _business_date(message),
        'version': 0,
        'turn_seq': 0,
        'next_ids': {'quote': 1, 'inquiry': 1, 'fuzzy_inquiry': 1, 'amendment': 1, 'deal': 1},
        'seen_message_ids': [],
        'sources': {},
        'quotes': [],
        'inquiries': [],
        'fuzzy_inquiries': [],
        'deals': [],
        'bond_anchors': {},
        'message_quote_links': {},
        'recent_batch_quote_ids': [],
        'recent_batch_inquiry_ids': [],
        'recent_directed_quote_ids': [],
        'recent_directed_quote_turn': 0,
        'focus_inquiry_id': None,
        'focus_inquiry_stack': [],
        'focus_quote_id': None,
        'focus_quote_turn': 0,
        'active_fuzzy_inquiry_id': None,
        'issues': [],
    }


def load_spot_state(state_json: str | dict | None, message: dict) -> dict:
    if not state_json or state_json == '{}':
        return initial_spot_state(message)
    if isinstance(state_json, str):
        import json
        parsed = json.loads(state_json)
    else:
        parsed = copy.deepcopy(state_json)
    parsed = restore_workflow_object(parsed, 'state')
    if not isinstance(parsed, dict) or not parsed.get('conversation_id'):
        return initial_spot_state(message)
    if str(parsed['conversation_id']) != str(message['conversation_id']):
        return initial_spot_state(message)
    # 旧归档可能只有成交和它的父询价号。缺失计数器时不能重用仍被引用的编号。
    counters = parsed.get('next_ids')
    if not isinstance(counters, dict):
        counters = parsed['next_ids'] = {}
    for kind, prefix in (('inquiry', 'si'), ('deal', 'bd'), ('quote', 'sq'), ('amendment', 'sam'),
                         ('fuzzy_inquiry', 'sfi')):
        if isinstance(counters.get(kind), int) and counters[kind] > 0:
            continue
        ids = []
        for collection in ('quotes', 'inquiries', 'fuzzy_inquiries', 'deals'):
            for row in parsed.get(collection) or []:
                ids.append(row.get(kind + '_id'))
                if kind == 'amendment':
                    ids.append((row.get('last_revision') or {}).get('amendment_id'))
        ids.extend((parsed.get('booked_inquiries') or {}).keys())
        for links in (parsed.get('message_quote_links') or {}).values():
            ids.extend(links or ())
        pattern = re.compile(prefix + r'-[a-f0-9]{6,8}-(\d{1,15})')
        counters[kind] = 1 + max((int(m[1]) for k in ids if (m := pattern.fullmatch(str(k)))), default=0)
    for key, default in initial_spot_state(message).items():
        parsed.setdefault(key, default)
    for anc in (parsed.get('bond_anchors') or {}).values():
        if isinstance(anc, dict) and not anc.get('aliases') and (anc.get('bond_code') or anc.get('bond_name')):
            anc['aliases'] = _build_bond_aliases(anc.get('bond_name'), anc.get('bond_code'), anc.get('market'))
    return parsed


def _alloc_id(state: dict, kind: str, prefix: str) -> str:
    counters = state.setdefault('next_ids', {'quote': 1, 'inquiry': 1, 'amendment': 1, 'deal': 1})
    idx = int(counters.get(kind, 1))
    counters[kind] = idx + 1
    if kind == 'deal':
        # 成交单 ID 与询价单 ID 完全独立（前缀 bd- 与哈希盐均与 si- 不同）
        deal_hash = hashlib.sha1((str(state['conversation_id']) + '|spot_deal').encode('utf-8')).hexdigest()[:8]
        return f'bd-{deal_hash}-{idx:04d}'
    conv_hash = hashlib.sha1(str(state['conversation_id']).encode('utf-8')).hexdigest()[:6]
    return f'{prefix}-{conv_hash}-{idx:04d}'


def _bond_key(bond_code: str | None, bond_name: str | None) -> str:
    if bond_code:
        clean_code, _ = split_code_market(bond_code)
        return f'CODE:{clean_code}'
    clean_name = re.sub(r'\s+|\([^()]*\)|BC$', '', str(bond_name or '')).upper()
    return f'NAME:{clean_name}' if clean_name else 'UNKNOWN'


def _build_bond_aliases(bond_name: str | None, bond_code: str | None, market: str | None = None) -> list[str]:
    aliases = []
    if bond_code:
        c, inferred = split_code_market(bond_code)
        mkt = market or inferred
        aliases.append(c)
        if mkt:
            aliases.append(f'{c}.{mkt}')
    if not bond_name:
        return aliases
    raw_name = re.sub(r'\s+', '', bond_name)
    aliases.append(raw_name)
    no_paren = re.sub(r'\([^()]*\)', '', raw_name)
    if no_paren and no_paren not in aliases:
        aliases.append(no_paren)
    no_bc = re.sub(r'(?:BC|[A-C]|\d{2,3})$', '', no_paren)
    # 剥离前导年份如 23/24/25/26
    body = re.sub(r'^(?:19|2[0-6])', '', no_paren)
    if len(body) >= 2 and body not in GENERIC_BOND_STEMS:
        aliases.append(body)
    # 针对永续/二级资本债生成简称，如 "25农行永续债02BC" -> "农行永续", "农业银行永续", "农行二级"
    for b_short, b_long in BANK_SHORT_ALIASES.items():
        if b_short in body:
            if '永续' in body:
                aliases.extend([f'{b_short}永续', f'{b_long}永续', f'{b_short}永续债'])
            if '二级' in body:
                aliases.extend([f'{b_short}二级', f'{b_long}二级'])
    # 剥离品种后缀提取发行人词干（如 "23厦门国际二级资本债02" -> "厦门国际", "厦门"；"25青山湖MTN001" -> "青山湖", "青山"）
    stem = re.sub(
        r'(?:MTN|PPN|SCP|CP|CD|GN|TLAC非资本债|二级资本债|二级|永续债|永续|[KYDFCG])[0-9A-Za-z()（）]*$',
        '',
        body,
        flags=re.I,
    )
    stem = re.sub(r'\d+$', '', stem)
    if len(stem) >= 2 and stem not in GENERIC_BOND_STEMS:
        aliases.append(stem)
        if len(stem) >= 3:
            for trim_suffix in ('国际', '控股', '国资', '城投', '金控', '投资', '集团', '集', '实业', '发展', '银行', '农商行', '农商', '湖', '城建', '水力', '水电', '能源', '产业'):
                if stem.endswith(trim_suffix) and len(stem) - len(trim_suffix) >= 2:
                    short_stem = stem[: -len(trim_suffix)]
                    if short_stem not in GENERIC_BOND_STEMS:
                        aliases.append(short_stem)
    return list(dict.fromkeys(a for a in aliases if len(a) >= 2))


def _field_anchor_key(state: dict, fields: dict) -> str | None:
    return _find_anchor_key(state, fields.get('bond_code'), fields.get('bond_name'), fields.get('market'))


def _find_anchor_key(state: dict, bond_code: str | None, bond_name: str | None, market=None) -> str | None:
    anchors = state.get('bond_anchors', {})
    def compatible(anchor):
        return not market or not anchor.get('market') or anchor['market'] == market

    if bond_code:
        c, suffix = split_code_market(bond_code)
        if not market and '.' in bond_code:
            market = suffix
        direct = f'CODE:{c}'
        if direct in anchors and compatible(anchors[direct]):
            return direct
        for k, a in anchors.items():
            if a.get('bond_code') == c and compatible(a):
                return k
    if bond_name:
        norm_n = re.sub(r'\s+|\([^()]*\)|BC$', '', bond_name).upper()
        for k, a in anchors.items():
            if not compatible(a) or (bond_code and a.get('bond_code') and a['bond_code'] != c):
                continue
            an = re.sub(r'\s+|\([^()]*\)|BC$', '', str(a.get('bond_name') or '')).upper()
            if an and an == norm_n:
                return k
    return None


def _default_quote_fields(**overrides) -> dict:
    base = {
        'bond_code': None,
        'market': None,
        'bond_name': None,
        'tenor_raw': None,
        'exercise_flag': None,
        'quote_side': 'ofr',
        'bid_yield_pct': None,
        'ofr_yield_pct': None,
        'bid_volume_wan': None,
        'ofr_volume_wan': None,
        'bid_volume_parts_wan': [],
        'ofr_volume_parts_wan': [],
        'yield_pct': None,
        'volume_wan': None,
        'net_price': None,
        'full_price': None,
        'valuation_cnbd': None,
        'valuation_csi': None,
        'coupon_pct': None,
        'rating_raw': None,
        'settlement_raw': None,
        'delivery_date': None,
        'delivery_date_cn': None,
        'delivery_date_full_cn': None,
        'broker_raw': None,
        'price_notation': 'ABSOLUTE',
        'raw_price_token': None,
        'anchor_yield_pct': None,
        'tags': [],
    }
    base.update(overrides)
    return base


def _upsert_bond_anchor(
    state: dict,
    *,
    bond_code: str | None,
    market: str | None,
    bond_name: str | None,
    tenor_raw: str | None = None,
    exercise_flag: str | None = None,
    quote_side: str | None = None,
    bid_yield_pct: float | None = None,
    ofr_yield_pct: float | None = None,
    valuation_cnbd: float | None = None,
    last_yield_pct: float | None = None,
    bid_volume_wan: float | None = None,
    ofr_volume_wan: float | None = None,
    net_price: float | None = None,
    full_price: float | None = None,
    book_source: str | None = None,
    quote_id: str | None = None,
    replace_price_form: bool = False,
    inquiry_id: str | None = None,
    message_id: str | None = None,
) -> dict:
    anchors = state.setdefault('bond_anchors', {})
    clean_code, inferred_mkt = split_code_market(bond_code) if bond_code else (None, None)
    mkt = market or inferred_mkt
    existing_key = _find_anchor_key(state, bond_code, bond_name, mkt)
    # 沿用首个市场的历史键。只有明确异市场同码时才为第二只券分配独立锚点。
    new_key = _bond_key(clean_code, bond_name)
    if mkt and new_key in anchors and anchors[new_key].get('market') not in (None, mkt):
        new_key = f'{new_key}.{mkt}'
    if existing_key and clean_code and existing_key.startswith('NAME:'):
        # 升级主键为 CODE:xxx
        old = anchors.pop(existing_key)
        key = new_key
        old['bond_key'] = key
        anchors[key] = old
    else:
        key = existing_key or new_key

    rec = anchors.setdefault(
        key,
        {
            'bond_key': key,
            'bond_code': clean_code,
            'market': mkt,
            'bond_name': bond_name,
            'category': classify_bond_category(bond_name, clean_code),
            'aliases': [],
            'tenor_raw': tenor_raw,
            'exercise_flag': exercise_flag,
            'bid_yield_pct': None,
            'ofr_yield_pct': None,
            'valuation_cnbd': None,
            'last_yield_pct': None,
            'bid_volume_wan': None,
            'ofr_volume_wan': None,
            'net_price': None,
            'full_price': None,
            'book_source': None,
            'last_quote_id': None,
            'last_inquiry_id': None,
            'updated_message_id': None,
            'turn_seq': 0,
        },
    )
    if clean_code and not rec.get('bond_code'):
        rec['bond_code'] = clean_code
    if mkt and not rec.get('market'):
        rec['market'] = mkt
    if bond_name and (not rec.get('bond_name') or len(bond_name) > len(str(rec.get('bond_name')))):
        rec['bond_name'] = bond_name
    rec['category'] = classify_bond_category(rec.get('bond_name'), rec.get('bond_code'))
    rec['aliases'] = _build_bond_aliases(rec.get('bond_name'), rec.get('bond_code'), rec.get('market'))
    if inquiry_id or quote_id or last_yield_pct is not None:
        rec.pop('info_source_id', None)
        rec.pop('historical_identity', None)
    if tenor_raw:
        rec['tenor_raw'] = tenor_raw
    if exercise_flag:
        rec['exercise_flag'] = exercise_flag
    if valuation_cnbd is not None:
        rec['valuation_cnbd'] = valuation_cnbd
    # 更换净价、全价或元价时清除上次价型，普通行情不改变既有询价锚点规则。
    if net_price is not None or replace_price_form:
        rec['net_price'] = net_price
    if full_price is not None or replace_price_form:
        rec['full_price'] = full_price
    if book_source in ('sent', 'received'):
        rec['book_source'] = book_source
    if quote_side in ('bid', 'ofr', 'bilateral'):
        rec['bid_yield_pct'] = bid_yield_pct
        rec['ofr_yield_pct'] = ofr_yield_pct
        rec['bid_volume_wan'] = bid_volume_wan
        rec['ofr_volume_wan'] = ofr_volume_wan
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        else:
            rec['last_yield_pct'] = valuation_cnbd if valuation_cnbd is not None else rec.get('valuation_cnbd')
    else:
        if bid_yield_pct is not None:
            rec['bid_yield_pct'] = bid_yield_pct
        if ofr_yield_pct is not None:
            rec['ofr_yield_pct'] = ofr_yield_pct
        if last_yield_pct is not None:
            rec['last_yield_pct'] = last_yield_pct
        elif ofr_yield_pct is not None:
            rec['last_yield_pct'] = ofr_yield_pct
        elif bid_yield_pct is not None:
            rec['last_yield_pct'] = bid_yield_pct
        elif valuation_cnbd is not None and rec.get('last_yield_pct') is None:
            rec['last_yield_pct'] = valuation_cnbd
        if bid_volume_wan is not None:
            rec['bid_volume_wan'] = bid_volume_wan
        if ofr_volume_wan is not None:
            rec['ofr_volume_wan'] = ofr_volume_wan
    if quote_id:
        rec['last_quote_id'] = quote_id
        if ofr_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_ofr_pct'] = ofr_yield_pct
        if bid_yield_pct is not None or quote_side in ('bid', 'ofr', 'bilateral'):
            rec['latest_quote_bid_pct'] = bid_yield_pct
        q_latest_y = (
            last_yield_pct
            if last_yield_pct is not None
            else (ofr_yield_pct if ofr_yield_pct is not None else bid_yield_pct)
        )
        if q_latest_y is not None or replace_price_form:
            rec['latest_quote_yield_pct'] = q_latest_y
    if inquiry_id:
        rec['last_inquiry_id'] = inquiry_id
    if message_id:
        rec['updated_message_id'] = message_id
    rec['turn_seq'] = state.get('turn_seq', 0)
    return rec


def _im_parties(message: dict) -> dict:
    im = message.get('im')
    return im if isinstance(im, dict) and im.get('self_id') and im.get('peer_id') else {}


def _ticket_institutions(message: dict) -> dict:
    """会话联系人和实际交易机构分开。只有机构列缺失时才尝试用对手名称匹配。"""
    return {
        'counterparty_institution': message.get('counterparty_institution') or message.get('counterparty_name'),
        'our_institution': message.get('our_institution'),
    }


def _dialog_parties(message: dict) -> dict[str, str]:
    """只比较两轮都明确给出的身份。对手类型是业务属性，不能作为不同人的证据。群聊允许多外部发言人不锁定单一对手。"""
    if message.get('conversation_type') == 'group':
        identity = {key: message.get(key) for key in ('session_id', 'source_account_id')}
        return {
            key: hashlib.sha256(value.encode()).hexdigest()[:24]
            for key, raw in identity.items() if (value := str(raw or '').strip())
        }
    im = _im_parties(message)
    if im:
        # 同一私聊的发送方向可能仅有目标账号，接收方向却带昵称。稳定账号优先。
        identity = {
            'source_account_id': im['self_id'], 'counterparty_id': im['peer_id'],
            'session_id': message.get('session_id'), 'counterparty_institution': message.get('counterparty_institution'),
            'collector_id': im.get('collector_id'), 'message_type': im.get('message_type'),
        }
    else:
        identity = {key: message.get(key) for key in (
            'session_id', 'source_account_id', 'our_trader_name', 'counterparty_id',
            'counterparty_name', 'counterparty_institution',
        )}
        sender = message.get('sender_name')
        if (message.get('message_direction') == 'received' and sender and identity['counterparty_name']
                and sender != identity['counterparty_name'] and not message.get('reply_to_message_id')
                and not message.get('reply_reference') and not message.get('target_quote_id')):
            # 标准成交单可同时存在发单人和单内交易对手，后者不等于会话发言人。
            tickets, tail = parse_deal_tickets(
                norm_spot_text(message.get('raw_text') or ''),
                message_direction=message.get('message_direction'),
                identity_profile=extract_identity_profile(message),
                **_ticket_institutions(message),
            )
            if tickets and not tail.strip() and all(
                    t.get('bond_code') and t.get('our_direction') and t.get('volume_wan')
                    and t.get('counterparty_name') and any(t.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price'))
                    for t in tickets):
                identity['counterparty_name'] = sender
    return {
        key: hashlib.sha256(value.encode()).hexdigest()[:24]
        for key, raw in identity.items() if (value := str(raw or '').strip())
    }


def _dialog_signature(message: dict) -> str:
    """同一聊天内仍可能切换账号或对手。只保存参与方指纹，不复制姓名。"""
    identity = [_dialog_parties(message), message.get('counterparty_type'), message.get('conversation_id')]
    return hashlib.sha256(json.dumps(identity, ensure_ascii=False, sort_keys=True).encode()).hexdigest()[:24]


def _party_conflict(state: dict, message: dict) -> bool:
    previous = state.get('dialog_parties') or {}
    if not previous:
        return False
    return any(key in previous and previous[key] != value for key, value in _dialog_parties(message).items())


def _same_recent_dialog(source, message, *, allow_undated=False):
    if (source.get('withdrawn') or source.get('dialog_signature') != _dialog_signature(message)
            or _business_date(source) != _business_date(message)):
        return False
    if (source.get('message_direction') == message.get('message_direction')
            and source.get('sender_id') != message.get('sender_id')):
        return False
    # 有些连续导入消息整段无时间，仍有明确先后次序。仅标的指代允许使用该顺序。
    if allow_undated and not (source.get('message_time') or message.get('message_time')):
        return True
    start = _message_epoch_hours(source.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    return start is not None and end is not None and 0 <= round((end - start) * 3600, 6) <= 300


def _recent_bond_sources(state, message):
    """只跨过紧挨着且未关联业务的对方应答。其他语句打断隐含的点价指代。"""
    recent = state['seen_message_ids'][:-1]
    sources = state['sources']
    if recent:
        previous = sources.get(recent[-1]) or {}
        if previous.get('unlinked_ack') and _same_recent_dialog(previous, message, allow_undated=True):
            recent = recent[:-1]
    return recent


def _intervening_comment(state, message, source_id):
    """有方向和数字的独立续报可跨一条紧邻的中性对方插话。单独点价不可跨越。"""
    mids = state['seen_message_ids']
    if (len(mids) < 3 or mids[-3] != source_id or message.get('message_direction') != 'sent'
            or not re.search(r'\d', message.get('raw_text') or '')
            or not _detect_direction(message.get('raw_text') or '', 'sent')[0]):
        return False
    comment = state['sources'].get(mids[-2]) or {}
    if not comment.get('unlinked_comment') or not _same_recent_dialog(comment, message):
        return False
    start = _message_epoch_hours(state['sources'][source_id].get('message_time'))
    middle = _message_epoch_hours(comment.get('message_time'))
    end = _message_epoch_hours(message.get('message_time'))
    return start is not None and start <= middle <= end and round((end - start) * 3600, 6) <= 10


def _remember_sent_bonds(state: dict, message: dict, rows: list[dict]) -> list[dict]:
    """本方贴出的行情只登记标的。保留旧交易锚点的原价、来源与时序。"""
    mentions = {}
    for row in rows:
        code, suffix = split_code_market(str(row.get('bond_code') or ''))
        name = row.get('bond_name')
        if not (code or name):
            continue
        market = row.get('market') or suffix
        key = _find_anchor_key(state, code, name, market)
        anchor = state['bond_anchors'].get(key)
        is_new = not anchor
        if not anchor or (code and not anchor.get('bond_code')):
            anchor = _upsert_bond_anchor(state, bond_code=code, market=market, bond_name=name)
        if is_new or anchor.get('info_source_id'):
            anchor['info_source_id'] = message['message_id']
        if not name and (not market or anchor.get('market') in (None, market)):
            name = anchor.get('bond_name')
        key = (code, market, name)
        mentions[key] = {'bond_code': code, 'market': market, 'bond_name': name}
    if mentions:
        source = state['sources'][message['message_id']]
        source['dialog_signature'] = _dialog_signature(message)
        source['bond_info_size'] = len(source['raw_text'])
        state['focus_bond_info'] = {
            'message_id': message['message_id'], 'turn_seq': state['turn_seq'],
            'bonds': list(mentions.values()),
        }
    return list(mentions.values())


def _sent_bond_anchor(state: dict, message: dict) -> dict | None:
    """给另一条明确指令提供券身份，不把转发内容登记为可供成交的对手盘口。"""
    focus = state.get('focus_bond_info') or {}
    source_id = focus.get('message_id')
    source = (state.get('sources') or {}).get(source_id)
    if not source or source.get('withdrawn') or len(focus.get('bonds') or []) != 1:
        return None
    if source_id != message['message_id'] and (
            not source.get('bond_info_only') or not _same_recent_dialog(source, message, allow_undated=True)
            or (_recent_bond_sources(state, message)[-1:] != [source_id]
                and not _intervening_comment(state, message, source_id))):
        return None
    bond = focus['bonds'][0]
    code, name = bond.get('bond_code'), bond.get('bond_name')
    return {**bond, 'bond_key': _bond_key(code, name), 'aliases': _build_bond_aliases(name, code, bond.get('market')),
            'mention_source': source_id}


def _complete_mention_rows(source):
    """状态已压缩、原文不完整时，不能把残留的前半行当作唯一档。"""
    raw = source.get('raw_text') or ''
    if (source.get('withdrawn') or source.get('message_direction') != 'sent'
            or source.get('bond_info_size') != len(raw)):
        return []
    return parse_market_quotes(norm_spot_text(raw))[0]


def _mentioned_terms(state: dict, anchor: dict | None) -> dict | None:
    """出现独立指令时再读被指代的原行。重复档不选择首档，也不从别的券借条件。"""
    source = (state.get('sources') or {}).get((anchor or {}).get('mention_source')) or {}
    rows = _complete_mention_rows(source)
    selected = [r for r in rows if _bond_key(r.get('bond_code'), r.get('bond_name')) == anchor['bond_key']
                and not (r.get('market') and anchor.get('market') and r['market'] != anchor['market'])]
    return selected[0] if len(selected) == 1 else None


def _mention_price(state: dict, anchor: dict | None, direction: str | None) -> float | None:
    """本方随后明确给出尾数或点价时，仅为该指令解读参考收益率。"""
    row = _mentioned_terms(state, anchor)
    if not row:
        return None
    side = 'bid' if direction == 'ofr' else 'ofr'
    value = row.get(side + '_yield_pct')
    return row.get('yield_pct') if value is None else value


def _take_size_from_mention(state, message, anchor, inquiry, text, size):
    """本方在转发完整盘口后明确点量，只给同券的未定价买入询价补入本方接受价格。"""
    source_id = (anchor or {}).get('mention_source')
    fields = inquiry['fields']
    if (not source_id or not size or size <= 0 or source_id == message['message_id']
            or message.get('conversation_type') == 'group' or not inquiry.get('created_by_our')
            or fields.get('our_direction') not in (None, 'bid') or fields.get('filled_volume_wan')
            or any(fields.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price',
                   'counter_yield_pct', 'counter_net_price', 'counter_full_price', 'counter_volume_wan'))
            or not re.fullmatch(r'(?:我|那我)?(?:点|给我|要)\s*\d+(?:\.\d+)?\s*(?:千?万|亿|kw?|w|e)?[了吧哈啦呀!！~～。]*',
                                text.strip(), re.I)
            or not _same_recent_dialog(state['sources'].get(source_id) or {}, message)
            or _is_focus_closed(state, inquiry) or not _matches_anchor(inquiry, anchor)):
        return None
    terms = _mentioned_terms(state, anchor)
    if not terms or terms.get('ofr_yield_pct') is None or (terms.get('ofr_volume_wan') or 0) < size:
        return None
    leg = (terms.get('market_prices') or {}).get('ofr') or {}
    if leg.get('risk') or leg.get('kind') not in (None, 'Y'):
        return None
    return terms['ofr_yield_pct']


def _mentioned_order(source_id, row):
    """只有新的承接指令才能使用。保留来源标识，不分配行情编号或写入对手盘口。"""
    return {'mention_source': source_id, 'fields': row, 'market_volume_only_side': row.get('_single_tail_side')}


def _anchor_reference_yield(anchor: dict | None, prefer_side: str | None = None) -> float | None:
    """所有尾数小数计算优先基于当前涉及债券文中贴入的最新行情里的价格计算。"""
    if not anchor:
        return None
    if prefer_side == 'bid':
        for k in ('latest_quote_ofr_pct', 'ofr_yield_pct', 'latest_quote_yield_pct', 'latest_quote_bid_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    if prefer_side == 'ofr':
        for k in ('latest_quote_bid_pct', 'bid_yield_pct', 'latest_quote_yield_pct', 'latest_quote_ofr_pct', 'ofr_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
            if anchor.get(k) is not None:
                return anchor[k]
    for k in ('latest_quote_yield_pct', 'latest_quote_ofr_pct', 'latest_quote_bid_pct', 'ofr_yield_pct', 'bid_yield_pct', 'last_yield_pct', 'valuation_cnbd'):
        if anchor.get(k) is not None:
            return anchor[k]
    return None


def _link_message_entity(state: dict, message_id: str, entity_id: str) -> None:
    links = state.setdefault('message_quote_links', {})
    arr = links.setdefault(message_id, [])
    if entity_id not in arr:
        arr.append(entity_id)


def _cancel_active_quote(state, quote, mid, quote_results, target_quote_ids):
    quote['status'] = 'cancelled'
    quote['version'] += 1
    quote['updated_message_id'] = mid
    qid = quote['quote_id']
    for order in state['inquiries']:
        if _is_focus_closed(state,order):
            continue
        f = order['fields']
        if (f.get('counter_market_quote_id') == qid or not f.get('counter_market_quote_id')
                and order.get('related_quote_ids') == [qid]):
            order['source_withdrawn'] = qid
    if state.get('focus_quote_id') == qid:
        state['focus_quote_id'] = None
    quote_results.append(copy.deepcopy(quote))
    target_quote_ids.append(qid)
    _link_message_entity(state, mid, qid)


def _active_inquiries(state: dict) -> list[dict]:
    return [
        inq for inq in state.get('inquiries', [])
        if inq.get('status') not in ('cancelled', 'filled', 'expired')
    ]


def _match_anchors_subset_in_text(anchors: list[dict], text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在指定债券锚点子集中匹配显式提及的券码、券名或简称；完全相同区间(idx, end)的同别名多券允许并列返回。"""
    if not anchors:
        return [], []
    matched = []
    spans = []

    alias_entries = []
    for a in anchors:
        for al in (a.get('aliases') or _build_bond_aliases(a.get('bond_name'), a.get('bond_code'), a.get('market'))):
            alias_entries.append((len(al), a.get('turn_seq', 0), al, a))
    alias_entries.sort(key=lambda x: (-x[0], -x[1]))

    occupied = [False] * len(text)
    names = list(_bond_name_matches(text, NEW_BOND_NAME_RE))
    exact_spans: set[tuple[int, int]] = set()
    seen_keys = set()
    for _, _, al, anchor in alias_entries:
        idx = text.find(al)
        if idx < 0:
            continue
        # 升级前保存的别名可能按数字前缀猜了市场，不能遮掉本句明确写出的不同市场。
        if anchor.get('market') and '.' in al:
            code_token = BOND_CODE_FULL_RE.fullmatch(al)
            if code_token and code_token[2].upper() != anchor['market']:
                continue
        if al.isdigit():
            if (idx > 0 and text[idx - 1] in '0123456789.') or (
                idx + len(al) < len(text) and text[idx + len(al)] in '0123456789.'
            ):
                continue
        end = idx + len(al)
        # 完整券名优先。不能先拿发行人或旧期次占掉一截，再把剩余的分层当价量。
        if any(m.start() <= idx and end <= m.end() and m.end() - m.start() > len(al)
               and not any(w in m[0] for w in NEW_BOND_NAME_STOPWORDS) for m in names):
            continue
        span = (idx, end)
        if span in exact_spans:
            if anchor['bond_key'] not in seen_keys:
                seen_keys.add(anchor['bond_key'])
                matched.append(anchor)
            continue
        if any(occupied[idx:end]):
            continue
        for i in range(idx, end):
            occupied[i] = True
        exact_spans.add(span)
        spans.append(span)
        if anchor['bond_key'] not in seen_keys:
            seen_keys.add(anchor['bond_key'])
            matched.append(anchor)

    if not matched and '银行的' in text:
        bank_anchors = [
            a for a in sorted(anchors, key=lambda x: -x.get('turn_seq', 0))
            if '银行' in str(a.get('bond_name') or '') or a.get('category') in ('二永', 'CD')
        ]
        if bank_anchors:
            matched.append(bank_anchors[0])
            pos = text.find('银行的')
            spans.append((pos, pos + 3))

    return matched, spans


def _match_explicit_bonds_in_text(state: dict, text: str) -> tuple[list[dict], list[tuple[int, int]]]:
    """在会话已知债券池中匹配显式提及的券码、券名或简称（L1_EXPLICIT_BOND）。"""
    anchors = list(state.get('bond_anchors', {}).values())
    return _match_anchors_subset_in_text(anchors, text)


def _single_name_evidence(text):
    """仅限整句补名，独立价量、批量、回单及询问继续进入原业务路径。"""
    value = strip_broker_decor(text).strip(' \t，,。!！~～')
    if not value or '\n' in value:
        return None
    corrected = re.match(r'^(?:券名|简称)?(?:更正为?|改为|应为|写错了)[\s:：,，]*', value)
    if corrected:
        value = value[corrected.end():]
    code, market, name, spans = _extract_new_bond_from_line(value)
    if not name:
        return None
    for start, end in sorted(spans, reverse=True):
        value = value[:start] + ' ' + value[end:]
    if re.search(r'[^\s(),，]', value):
        return None
    return {'bond_code': code, 'market': market, 'bond_name': name, 'corrected': bool(corrected)}


def _extract_new_bond_from_line(line: str) -> tuple[str | None, str | None, str | None, list[tuple[int, int]]]:
    """从单句询价中提取全新出现的债券代码与债券简称（尚未在 bond_anchors 中注册时使用）。"""
    spans = []
    bond_code, market = None, None
    cm = BOND_CODE_FULL_RE.search(line)
    if not cm:
        cm = re.search(r'(?<![0-9.])(\d{6,9})(?=\s+[\dA-Za-z\u4e00-\u9fff]{2,})', line)
    if cm:
        bond_code, market = split_code_market(cm.group(0))
        spans.append(cm.span())

    work = list(line)
    for a, b in spans:
        for i in range(a, b):
            work[i] = ' '
    work_s = ''.join(work)

    # 支持括号包代码的格式如 "25沪临Y2 (258388.SH)"、"24荆交旅 (256386.SH)" 或常规简称 "24蚌高01"、"共建02优"
    nm = next(_bond_name_matches(work_s, NEW_BOND_NAME_RE), None)
    bond_name = None
    if nm:
        cand = nm.group(0)
        if (
            not re.fullmatch(r'[0-9a-f]{6,}', cand, re.I)
            and not re.fullmatch(r'\d+(?:Y|D|M|BP|kw|k|w|e|万|亿)', cand, re.I)
            and (not any(w in cand for w in NEW_BOND_NAME_STOPWORDS)
                 or (('中债' in cand or '中证' in cand) and re.fullmatch(BOND_STRUCTURED_NAME_PAT, cand)))
        ):
            # 券名词法也允许括号内的简称修饰，纯数字券码则应与名称拆开。
            bond_name = re.sub(r'\(\d{6,9}\)$', '', cand) if not bond_code else cand
            name_end = nm.start() + len(bond_name)
            spans.append((nm.start(), name_end))
            # 终端逐项列示的券名、无后缀券码、面值。只接纳同一个名下的相邻代码，
            # 不把独立面值、约定号、席位或 QT 号码作为券码交给后续模型猜测。
            if not bond_code:
                tail = line[name_end:]
                token = re.match(
                    r'\s*(?:\(\s*(?P<paren>\d{6,9})\s*\)'
                    r'|[,、:]?\s*(?:债券代码|证券代码|券码|代码)\s*:?\s*(?P<label>\d{6,9})(?![\d.])'
                    r'|[,、]\s*(?P<bare>\d{6,9})\s*[,、]\s*'
                    r'(?=(?:面值|金额|数量|报量)\s*[:：]?\s*\d|\d+(?:\.\d+)?\s*(?:万|亿|千|kw|k|w|e)(?![a-z])))',
                    tail, re.I,
                )
                if token is None and re.search(r'(?:[Tt]|\d)?\s*\+\s*[012](?!\d)', line[:nm.start()]):
                    # 表格换行时数量可能已落在下一分句，上一行以单独的代码列和逗号结束。
                    token = re.fullmatch(r'\s*[,、]\s*(?P<bare>\d{6,9})\s*[,、]\s*', tail)
                if token:
                    group = token.lastgroup
                    bond_code, market = split_code_market(token[group])
                    a, b = token.span(group)
                    spans.append((name_end + a, name_end + b))
    return bond_code, market, bond_name, spans


def _starts_with_own_bot_marker(text: str, profile: dict | None = None) -> bool:
    s = str(text or '').lstrip()
    if not s:
        return False
    prof = _as_profile(profile)
    for pat in prof.get('own_bot_name_patterns') or ():
        if pat and re.match(r'^(?:来自\s*)?' + re.escape(pat), s):
            return True
    if prof.get('enable_test_mask_aliases') and re.match(r'^(?:来自\s*)?中国理财机器人', s):
        return True
    return False


def _ends_with_own_bot_marker(text: str, profile: dict | None = None) -> bool:
    s = str(text or '').rstrip()
    if not s or '来自' not in s:
        return False
    prof = _as_profile(profile)
    for pat in prof.get('own_bot_name_patterns') or ():
        if pat and pat in s and re.search(r'(?:^|\s+)来自\s*' + re.escape(pat) + r'.*$', s):
            return True
    if prof.get('enable_test_mask_aliases') and '中国理财机器人' in s and re.search(r'(?:^|\s+)来自\s*中国理财机器人.*$', s):
        return True
    return False


def _strip_own_bot_marker(line: str, profile: dict | None = None) -> str:
    s = str(line or '')
    prof = _as_profile(profile)
    pats = [p for p in (prof.get('own_bot_name_patterns') or ()) if p]
    if prof.get('enable_test_mask_aliases') and '中国理财机器人' not in pats:
        pats.append('中国理财机器人')
    for pat in pats:
        if pat not in s:
            continue
        ep = re.escape(pat)
        s = re.sub(r'^(?:来自\s*)?' + ep + r'[\s:：,，]*', '', s)
        if '来自' in s:
            s = re.sub(r'\s+来自\s*' + ep + r'.*$', '', s)
    if '来自' in s and '理财机器人' in s:
        s = re.sub(r'\s+来自(?:华夏|中国)?理财机器人.*$', '', s)
    return s.strip()


def _own_identity_name_regex(profile: dict | None = None) -> str:
    prof = _as_profile(profile)
    names: list[str] = []
    for k in ('org_aliases', 'own_product_prefixes', 'own_account_names'):
        for item in prof.get(k) or ():
            tok = str(item or '').strip()
            if tok and tok not in names:
                names.append(tok)
    if prof.get('enable_test_mask_aliases'):
        for tok in ('中国理财', 'XX理财'):
            if tok not in names:
                names.append(tok)
    names.sort(key=len, reverse=True)
    return '|'.join(re.escape(x) for x in names)


def _resolve_effective_message_direction(message: dict, identity_profile: dict | None = None) -> tuple[str, str]:
    """统一判定单条消息的生效方向 ('sent' | 'received') 与发言方角色（DIR-P0-2 / DIR-P0-3）。"""
    prof = _as_profile(identity_profile)
    raw_dir = message.get('message_direction')
    im = message.get('im') if isinstance(message.get('im'), dict) else {}
    sender_id = message.get('sender_id') or im.get('sender_id')
    sender_name = message.get('sender_name') or im.get('sender_name')
    sender_org = message.get('sender_org') or message.get('sender_institution') or im.get('sender_org')
    self_id = message.get('self_id') or im.get('self_id')
    raw_role = message.get('sender_party_role') or message.get('role_raw')
    resolved_dir, party_role = resolve_sender_party(
        sender_id=sender_id,
        sender_name=sender_name,
        sender_org=sender_org,
        self_id=self_id,
        raw_role=raw_role,
        our_party=message.get('our_party'),
        counterparty=message.get('counterparty_name'),
        profile=prof,
    )
    if party_role in ('own_trader', 'own_colleague', 'own_bot') and resolved_dir == 'sent':
        strong_own = bool(
            is_own_bot_uin(sender_id, prof)
            or is_own_bot_name(sender_name, prof)
            or (self_id and sender_id and str(self_id).strip() == str(sender_id).strip())
            or is_own_trader_uin(sender_id, prof)
            or is_own_trader_name(sender_name, prof)
            or (sender_org and classify_institution_tier(sender_org, prof) >= 2)
        )
        if strong_own or raw_dir is None:
            return 'sent', party_role

    raw_text = str(message.get('raw_text') or '')
    if _starts_with_own_bot_marker(raw_text, prof):
        return 'sent', 'own_bot'
    non_empty_lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
    if non_empty_lines and all(_ends_with_own_bot_marker(ln, prof) for ln in non_empty_lines):
        return 'sent', 'own_bot'

    if raw_dir in ('sent', 'received'):
        return raw_dir, (party_role if party_role != 'unknown' else ('own_trader' if raw_dir == 'sent' else 'counterparty'))
    if resolved_dir in ('sent', 'received'):
        return resolved_dir, party_role
    return 'received', 'unknown'


def _inquiry_has_our_involvement(inq: dict | None) -> bool:
    if not isinstance(inq, dict):
        return False
    if inq.get('created_by_our') or inq.get('our_participated'):
        return True
    f = inq.get('fields') or {}
    return any(f.get(k) is not None for k in ('yield_pct', 'volume_wan', 'net_price', 'full_price', 'our_account_raw'))


def _is_group_third_party_cross_match(
    state: dict,
    message: dict,
    inq: dict | None,
    anc: dict | None,
    text: str,
    identity_profile: dict | None = None,
) -> bool:
    """DIR-P0-3：群聊中两段不同外部发言人的 received 消息，若我方从未参与且原文未点名本方机构，禁止撮合为我方成交/对峙。"""
    if message.get('conversation_type') != 'group':
        return False
    if message.get('message_direction') == 'sent':
        return False
    if has_explicit_own_institution_evidence(text, identity_profile):
        return False
    cur_sid = str(message.get('sender_id') or '').strip()
    if inq is not None:
        if _inquiry_has_our_involvement(inq):
            return False
        inq_cp = str(inq.get('counterparty_sender_id') or '').strip()
        if not inq_cp:
            src_rec = (state.get('sources') or {}).get(str(inq.get('created_message_id') or '')) or {}
            inq_cp = str(src_rec.get('sender_id') or '').strip()
        if cur_sid and inq_cp and cur_sid != inq_cp:
            return True
    if inq is None and anc is not None:
        last_q = next((q for q in reversed(state.get('quotes') or []) if q['quote_id'] == anc.get('last_quote_id')), None)
        if last_q is not None and last_q.get('message_direction') == 'received':
            q_sid = str(last_q.get('sender_id') or '').strip()
            if cur_sid and q_sid and cur_sid != q_sid:
                return True
    return False


def _detect_direction(
    line: str,
    direction: str | None,
    *,
    identity_profile: dict | None = None,
) -> tuple[str | None, str | None]:
    """返回 (our_direction, speaker_side)。
    - speaker_side: 说话人自身表达的方向 ('bid' 或 'ofr')
    - our_direction: 折算为本方视角的交易方向 ('bid'=我方买入, 'ofr'=我方卖出)
    """
    s = line.strip()
    is_sent = (direction == 'sent')
    prof = _as_profile(identity_profile)

    # 我方询问对方是否出/有ofr："2.26出吗"、"27有出吗"、"这个有出吗"、"有什么ofr吗"、"你卖吗" -> 我方想买 (our_direction='bid')
    if is_sent and re.search(
        r'(?:(?:有|还(?:能|可以)?|你|你们|您)\s*)?(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*(?:ofr|offer)\s*(?:吗|嘛|么)?',
        s,
        re.I,
    ):
        return 'bid', 'bid'
    # 我方询问对方是否收/买/有bid："2.26收吗?"、"2.26买吗?"、"有bid吗?"、"你收2000吗?" -> 我方想卖 (our_direction='ofr')
    if is_sent and re.search(
        r'(?:(?:有|还(?:能|可以)?|你|你们|您)\s*)?(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*bid\s*(?:吗|嘛|么)',
        s,
        re.I,
    ):
        return 'ofr', 'ofr'
    # 对方询问我方是否收/买："还能多收吗"、"还收吗"、"还要吗"、"2.26收吗" -> 我方为 bid
    if not is_sent and re.search(
        r'还能多收(?:吗|嘛|么)|还收(?:吗|嘛|么)|还要(?:吗|嘛|么)'
        r'|(?:(?:你|你们|您)\s*)?(?:收(?!到|益|盘)|买)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)',
        s,
    ):
        return 'bid', 'ofr'
    # 对方询问我方是否出/卖/有ofr："2.26出吗?"、"还能出吗?"、"有ofr吗?"、"你卖吗?" -> 对方想买，我方为 ofr
    if not is_sent and re.search(
        r'(?:(?:还(?:能|可以)?|有|你|你们|您)\s*)?(?:出|卖)(?:\s*\d+(?:\.\d+)?\s*(?:kw|k|ed|e|w|万|亿)?)?\s*(?:吗|嘛|么)'
        r'|有(?:什么)?\s*(?:ofr|offer)\s*(?:吗|嘛|么)',
        s,
        re.I,
    ):
        return 'ofr', 'bid'
    # 经纪商盘口/成交播报："你/你们/您 Bid2.27"、"华夏理财 bid 2.27"、"华夏理财 tkn 中信"、"华夏理财 gvn 中信"
    if not is_sent:
        if re.search(r'(?:你|你们|您)\s*(?:的\s*)?(?<![A-Za-z])bid(?![A-Za-z])', s, re.I):
            return 'bid', 'ofr'
        if re.search(r'(?:你|你们|您)\s*(?:的\s*)?(?<![A-Za-z])(?:ofr|offer)(?![A-Za-z])', s, re.I):
            return 'ofr', 'bid'
        own_pat = _own_identity_name_regex(prof)
        if own_pat:
            s_clean = _strip_external_lookalikes(s, prof)
            if re.search(rf'(?:{own_pat})\s*(?:的\s*)?(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])', s_clean, re.I):
                return 'bid', 'ofr'
            if re.search(rf'(?:{own_pat})\s*(?:的\s*)?(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])', s_clean, re.I):
                return 'ofr', 'bid'
            if re.search(rf'(?<![A-Za-z])(?:tkn|taken)(?![A-Za-z])\s*(?:{own_pat})', s_clean, re.I):
                return 'ofr', 'bid'
            if re.search(rf'(?<![A-Za-z])(?:gvn|given)(?![A-Za-z])\s*(?:{own_pat})', s_clean, re.I):
                return 'bid', 'ofr'

    has_bid_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])|(?<![充查回拒代应])收(?!到|益|盘)|买入|(?<![不别没未卖])买(?=\s*\d|$)|押\s*\d|(?:点一下|点点|点了吧|点吧|点了|点~|\d\s*点|(?<![不别没未])(?:可以|能|我|就|直接)\s*点)|来\s*\d|给我|给偶|(?<!不)(?:要\s*\d|要了|也可以要|这个要|我要(?!出|卖))',
            s,
            re.I,
        )
    )
    has_ofr_kw = bool(
        re.search(
            r'(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])|我也出|挂卖|(?<![退发不没未别卖能])出(?:\s*\d|给|吧|了|$)'
            r'|(?<![退发不没未别卖能报提给])出\s*(?:净价|全价|行权|到期|收益率)\s*[:：]?\s*\d'
            r'|(?<![不没])能出|卖出|(?<![不别没未买挂])卖(?!光|完|空|掉|不了|不出|不掉|不动|方)|给你|(?<!出)给(?=[1-9]\d{2,}|\s*[1-9]\d*\s*(?:kw|k|ed|e|w|千万|亿元|万元|亿|万))',
            s,
            re.I,
        )
    )

    if has_bid_kw and not has_ofr_kw:
        return ('bid', 'bid') if is_sent else ('ofr', 'bid')
    if has_ofr_kw and not has_bid_kw:
        return ('ofr', 'ofr') if is_sent else ('bid', 'ofr')
    return None, None


def _deal_revision(amendment):
    """确认回单只引用这份修订，不重新发出修改。状态里无需保存整份成交快照。"""
    # 账本同步两个清算字段，业务修订只把同一项变化列一次。两者取值不同时保留全部证据。
    operations = amendment.get('operations') or []
    settlement = next((op for op in operations if op.get('field') == 'settlement_raw'), None)
    return {**{k: amendment.get(k) for k in (
        'deal_id', 'inquiry_id', 'amendment_id', 'base_version', 'version', 'source_message_id', 'source_turn',
    )}, 'status': 'modified', 'operations': [
        {k: op[k] for k in ('field', 'old_value', 'new_value', 'operation', 'raw_token',
                            'match_source', 'product_id', 'score', 'start', 'end') if k in op}
        for op in operations if not (
            settlement and op.get('field') == 'clearing_time'
            and all(op.get(k) == settlement.get(k) for k in ('old_value', 'new_value'))
        )
    ]}


def _live_deals(state: dict) -> list[dict]:
    return [d for d in (state.get('deals') or []) if d.get('status') not in ('withdrawn', 'cancelled', 'allocated')]


def _deal_by_id(state: dict, deal_id: str | None) -> dict | None:
    if not deal_id:
        return None
    for deal in _live_deals(state):
        if deal.get('deal_id') == deal_id:
            return deal
    return None


def _deal_on_message_day(state: dict, deal: dict, message: dict) -> bool:
    """跨日复用会话时，按成交来源日判断，不能用后续修改时间把旧成交变为今日成交。"""
    msg_day = _business_date(message)
    if msg_day == '1970-01-01':
        msg_day = state.get('business_date') or '1970-01-01'
    if not msg_day or msg_day == '1970-01-01':
        return True
    source = (state.get('sources') or {}).get(str(deal.get('source_message_id') or '')) or {}
    day = deal.get('trade_day')
    if not day or day == '1970-01-01':
        day = _business_date(source) if source.get('message_time') else state.get('business_date')
    return not day or day == '1970-01-01' or day == msg_day


def _same_ticket_prices(fields, ticket):
    """同笔完整单至少有一项同型价格可比，所有共同价型必须逐项一致。"""
    common = [k for k in _OFFER_PRICE_KEYS if fields.get(k) is not None and ticket.get(k) is not None]
    return bool(common) and all(_num_close(fields[k], ticket[k], tol=0) for k in common)


def _norm_char_offsets(raw):
    """按字符簇（基字符+Unicode 组合音标，或 \r\n）执行 norm_spot_text，返回归一文本及各字符原文下标。"""
    chars, offs, i, n = [], [], 0, len(raw)
    while i < n:
        if raw[i] == '\r':
            chars.append('\n')
            offs.append(i)
            i += 2 if i + 1 < n and raw[i + 1] == '\n' else 1
            continue
        j = i + 1
        while j < n and unicodedata.combining(raw[j]):
            j += 1
        piece = norm_spot_text(raw[i:j])
        chars.append(piece)
        offs.extend([i] * len(piece))
        i = j
    return ''.join(chars), offs + [n]


def _norm_raw_offsets(raw, norm_raw):
    """norm_raw（归一、去占位符、去首尾空白）到原文的坐标表。无法逐簇对齐时返回 None。"""
    text, offs = _norm_char_offsets(raw)
    if text != norm_spot_text(raw):
        return None
    out, mapped, last = [], [], 0
    for m in PLACEHOLDER_NOISE_RE.finditer(text):
        out += [text[last:m.start()], ' ']
        mapped += offs[last:m.start()] + [offs[m.start()]]
        last = m.end()
    out.append(text[last:])
    mapped += offs[last:-1]
    text = ''.join(out)
    lead = len(text) - len(text.lstrip())
    if text.strip() != norm_raw:
        return None
    return mapped[lead:lead + len(norm_raw)] + [len(raw)]


def _map_ticket_offsets(raw_text, norm_raw, positions):
    """将 norm_raw 中的单据起始坐标映回 raw_text；无法逐簇对齐时按单据首行片段顺序定位，避免错位切片。"""
    if not positions or raw_text == norm_raw:
        return list(positions)
    offsets = _norm_raw_offsets(raw_text, norm_raw)
    if offsets is not None:
        return [offsets[min(p, len(offsets) - 1)] for p in positions]
    mapped, cursor = [], 0
    for p in positions:
        seg = norm_raw[p:].splitlines()[0].strip() if p < len(norm_raw) else ''
        hit = -1
        for probe in (seg[:24], seg[:12], seg[:6]):
            if probe:
                hit = raw_text.find(probe, cursor)
                if hit >= 0:
                    break
        if hit < 0:
            hit = cursor
        mapped.append(hit)
        cursor = hit
    return mapped


def _quote_fields_for_inquiry(quote: dict) -> dict:
    """行情单侧尾量只表示市场可供量，保留其原来在对话中的未报量语义。"""
    fields = quote['fields']
    side = quote.get('market_volume_only_side')
    if side not in ('bid', 'ofr'):
        return fields
    return {**fields, side + '_volume_wan': None, side + '_volume_parts_wan': [], 'volume_wan': None}


def _closed_quote_ids(state: dict) -> set[str]:
    """已结案的原报价只供追溯，重新报价须取得独立编号。"""
    return {
        qid
        for i in state.get('inquiries', [])
        if _is_focus_closed(state, i)
        for qid in i.get('related_quote_ids') or []
    }


def _align_accepted_price(fields: dict, *, from_counter: bool) -> bool:
    """按被接受的一侧整组对齐，保留同报的收益率和现金价，清掉另一侧独有的旧价格。"""
    src, dst = ('counter_', '') if from_counter else ('', 'counter_')
    if not any(fields.get(src + key) is not None for key in _OFFER_PRICE_KEYS):
        return False
    for key in _OFFER_PRICE_KEYS:
        fields[dst + key] = fields.get(src + key)
    form = fields.get('counter_price_form' if from_counter else 'our_price_form') or '收益率'
    if fields.get('yield_pct') is None:
        form = '全价' if fields.get('full_price') is not None else '净价'
    if from_counter:
        fields['our_price_form'] = form
        if form in ('净价', '全价') or fields.get('price_notation') in ('NET_PRICE', 'FULL_PRICE'):
            fields['price_notation'] = {'净价': 'NET_PRICE', '全价': 'FULL_PRICE'}.get(form, 'ABSOLUTE')
    else:
        fields['counter_price_form'] = form
    return True


def _sync_closed_size(order, deal, mid):
    """改单与撤单只刷新该已结案记录的显示。多笔共用父单的旧记录不拼量。"""
    if order.get('closed_deal_ids') or order.get('closed_deal_id') not in (None, deal['deal_id']):
        return
    f = order['fields']
    f['remaining_volume_wan'] = 0.0
    f['filled_volume_wan'] = (0.0 if deal.get('status') in ('withdrawn','cancelled')
                              else deal.get('credited_volume_wan') or 0.0)
    if order.get('status') == 'partial_filled':
        order['status'] = 'filled'
    if deal.get('status') in ('withdrawn','cancelled'):
        return
    if order.get('updated_message_id') != mid:
        order['version'] = int(order.get('version') or 1) + 1
    order['updated_message_id'] = mid
    order['deal_locked'] = True


def _norm_deal_bond_name(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|BC$', '', str(name or '')).upper()


def _norm_cp_name(name: str | None) -> str:
    s = norm_spot_text(str(name or ''))
    return re.sub(r'[\s,，。.、:：;；]|（[^（）]*）|\([^()]*\)', '', s)


def _norm_settlement_key(raw: str | None, message_time: str | None) -> tuple[str | None, int | None] | None:
    """清算按「日期+速度」规范化：(MM.DD 或 None, 速度 N 或 None)。今天/明天/后天按消息日期换算成日期；
    不做 T+N 换算等价（12.19+1 与 12.20+0 不同）。解析不出日期也解析不出速度时返回 None（不可比）。"""
    s = norm_spot_text(str(raw or '')).replace(' ', '')
    if not s:
        return None
    date = None
    m = (re.search(r'(?<!\d)(\d{1,2})[.\-/月](\d{1,2})(?!\d)', s)
         or re.search(r'(?<!\d)(0[1-9]|1[0-2])(0[1-9]|[12]\d|3[01])(?=\+\d)', s))
    if m:
        date = f'{int(m.group(1)):02d}.{int(m.group(2)):02d}'
    else:
        rel = {'今天': 0, '今日': 0, '明天': 1, '明日': 1, '后天': 2}
        for w, off in rel.items():
            if w in s and message_time:
                base = _parse_beijing_date(message_time)
                if base is not None:
                    d = base + timedelta(days=off)
                    date = f'{d.month:02d}.{d.day:02d}'
                else:
                    date = None
                break
    sp = re.search(r'\+\s*(\d+)', s)
    speed = int(sp.group(1)) if sp else None
    if date is None and speed is None:
        return None
    return date, speed


def _settlement_conflict(a: tuple | None, b: tuple | None) -> bool:
    if a is None or b is None:
        return False
    if a[0] and b[0] and a[0] != b[0]:
        return True
    return a[1] is not None and b[1] is not None and a[1] != b[1]


def _deal_message_time(state: dict, deal: dict) -> str | None:
    src = (state.get('sources') or {}).get(str(deal.get('updated_message_id') or deal.get('source_message_id') or '')) or {}
    return src.get('message_time')


def _deal_chain(deal: dict) -> list[dict]:
    chain = deal.get('confirmation_chain')
    if isinstance(chain, list) and chain:
        return chain
    stage = deal.get('confirmation_stage') or (deal.get('fields') or {}).get('confirmation_stage')
    return [{'stage': stage, 'message_id': deal.get('source_message_id')}] if stage else []


def _deal_bond_same(deal_fields: dict, deal_dict: dict, *, complete_inquiry=False) -> bool:
    def identity(fields):
        code, _, suffix = str(fields.get('bond_code') or '').upper().partition('.')
        return code, suffix or fields.get('market')

    c1, a = identity(deal_fields)
    c2, b = identity(deal_dict)
    if a and b and a != b:
        return False
    if c1 and c2:
        return c1 == c2 and not _bond_identity_conflict(deal_fields.get('bond_name'), deal_dict.get('bond_name'))
    n1, n2 = _norm_deal_bond_name(deal_fields.get('bond_name')), _norm_deal_bond_name(deal_dict.get('bond_name'))
    return bool(n1 and n2 and (n1 == n2 or (
        complete_inquiry and not c1 and c2 and deal_dict.get('our_direction')
        and _bond_name_extension(n1, n2)
    )))


def _inquiry_on_message_day(state, inquiry, message):
    msg_day = _business_date(message)
    if msg_day == '1970-01-01':
        msg_day = state.get('business_date') or '1970-01-01'
    if not msg_day or msg_day == '1970-01-01':
        return True
    day = inquiry.get('business_date')
    if not day or day == '1970-01-01':
        source = state.get('sources', {}).get(inquiry.get('created_message_id')) or {}
        if source.get('message_time'):
            day = _business_date(source)
        elif inquiry.get('status') in ('inquiring', 'negotiating', 'matched'):
            day = state.get('business_date')
        else:
            # 既无落盘 business_date 又已从 sources 淘汰的终态历史询价，绝不回退误判为今日
            return False
    return not day or day == '1970-01-01' or day == msg_day


def _counterparty_names_compatible(cp: str, other: str) -> bool:
    """RULE-P1-1：允许前缀/词根对齐的简称与法定全称匹配（如『兴银理财』↔『兴银理财有限责任公司』），
    排除母行与子公司牌照差异（如『甲银行』vs『甲银行理财』）及非同源尾部子串（如『国信』vs『交银国信』）。"""
    if not cp or not other or cp == other:
        return True
    longer, shorter = (other, cp) if len(other) >= len(cp) else (cp, other)
    if longer.startswith(shorter):
        extra = longer[len(shorter):]
    elif longer.startswith('中国' + shorter) and len(shorter) >= 2 and shorter not in _GENERIC_CP_TYPE_WORDS:
        extra = longer[2 + len(shorter):]
    else:
        return False
    return not any(tag in extra for tag in _CP_ENTITY_SUBSIDIARY_TAGS)


def _agreement_conflict(fields: dict, ticket: dict) -> bool:
    old, new = fields.get('agreement_no'), ticket.get('agreement_no')
    return bool(old and new and old != new)


def _ticket_institution(fields: dict) -> str:
    """只比较明确的机构。账户换名、空白占位和会话联系人不能充当另一个机构。"""
    raw = str(fields.get('counterparty_name') or '').strip()
    if not raw or fields.get('counterparty_from_session') or raw in ('【】', '待定', '待补'):
        return ''
    if raw == fields.get('counterparty_account_raw'):
        org = _TICKET_INST_EXTRACT_RE.match(raw)
        return _norm_cp_name(org[1]) if org else ''
    return _norm_cp_name(raw)


def _dialog_institution(message: dict) -> str:
    """单聊的机构列独立于联系人。空值、联系人占位及中介装饰不锁定交易主体。"""
    if message.get('conversation_type') == 'group':
        return ''
    org = _norm_cp_name(message.get('counterparty_institution'))
    if org in ('', '【】', '待定', '待补', '未知', '-', '--') or not strip_broker_decor(org).strip():
        return ''
    if org == _norm_cp_name(message.get('counterparty_name')) and not _NAMED_TRADE_PARTY.fullmatch(org):
        return ''
    return org


def _bound_institution(fields: dict, message: dict) -> str:
    """口头成交常只保留会话联系人。即使该字段未补全，独立的对方机构仍然有效。"""
    return _ticket_institution(fields) or _dialog_institution(message)


def _opposite_institution_conflict(fields: dict, ticket: dict, message: dict) -> bool:
    original = _bound_institution(fields, message)
    other = _ticket_institution(ticket)
    return not (_counterparty_names_compatible(original, other) or _ticket_party_matches(other, original))


def _valid_trade_size(quantity):
    """仅校验本笔数量的合法性，不能使用历史询价量限制改量或确认单。"""
    return (type(quantity) in (int, float, Decimal) and Decimal(str(quantity)).is_finite()
            and quantity > 0)


def _supplement_ticket_prices(fields: dict, ticket: dict) -> bool:
    if not _same_ticket_prices(fields, ticket):
        return False
    additions = {k: ticket[k] for k in _OFFER_PRICE_KEYS if fields.get(k) is None and ticket.get(k) is not None}
    fields.update(additions)
    return bool(additions)
