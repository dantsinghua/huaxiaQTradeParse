"""现券工作流主数据索引、规范化补全、实体查表与输出打包。"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta, timezone
import json
import math
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.workflow_wire import loads_workflow_field, pack_workflow_object, workflow_side_json
    from huaxia.identity import (
        counterparty_org_text, extract_identity_profile, resolve_sender_party, slot_entity_type,
    )

def _reference_candidates(index):
    if not index:
        return []
    by_meta = index[2] if len(index) > 2 and isinstance(index[2], dict) else {}
    out = []
    for code, markets in index[1].items():
        for market, name in markets.items():
            entry = {'bond_code': code, 'market': market, 'bond_name': name}
            meta = by_meta.get((code, market)) or {}
            if meta.get('full_name'):
                entry['full_name'] = meta['full_name']
            if meta.get('aliases'):
                entry['aliases'] = list(meta['aliases'])
            out.append(entry)
    return out


def _unwrap_spot_model_json_text(raw):
    """剥离 Dify 1.18 推理模型可能附带的 <details...Thinking...</details> / <think>...</think> 前缀与代码块围栏。"""
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    thinking_html = (
        '<details style="color:gray;background-color: #f8f8f8;'
        'padding: 8px;border-radius: 4px;" open> '
        '<summary> Thinking... </summary>'
    )
    if s.startswith(thinking_html):
        end_idx = s.find('</details>', len(thinking_html))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_REASONING_WRAPPER')
        s = s[end_idx + len('</details>'):].strip()
    elif s.startswith('<think>'):
        end_idx = s.find('</think>', len('<think>'))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_THINK_WRAPPER')
        s = s[end_idx + len('</think>'):].strip()
    s = re.sub(r'^```(?:json)?\s*|\s*```$', '', s.strip())
    return s.strip()


def _spot_security_scan(value):
    handler = globals().get('scan_prompt_input')
    if handler is None:
        from huaxia.prompt_injection import scan_prompt_input as handler
    return handler(value)


def _spot_engine():
    # 轻量 prompt 只需读状态与构造短路回执，完整归约器仅内联到 pre / merge。
    if 'load_spot_state' in globals():
        return globals()
    from huaxia import spot_bond_context
    return vars(spot_bond_context)


def _spot_ocr_normalization_trace(text):
    """OCR 转录归一化留痕（Dify 代码节点内联了 huaxia/ocr_normalize.py 时直接用全局函数）。"""
    handler = globals().get('ocr_normalization_trace')
    if handler is None:
        from huaxia.ocr_normalize import ocr_normalization_trace as handler
    return handler(text)


# 方向线索：先屏蔽券码/券名，再去掉含方向字却不表方向的复合词，英文词要求词边界。
_SPOT_DIR_NON_CUE_RE = re.compile(
    r'收益率?|收到|收盘|收藏|收货|收款|回收|进出|买卖|一点点?|晚点|快点|早点|差点|有点|半点|重点|点位|点数|几点|'
    r'不要|需要|主要|重要|只要|想要|将要|紧要|要求|要是|概要|纲要|'
    r'出价|出来|出现|发出|退出|支出|外出|演出|出差|出错|出发|出问题|拿不准'
)

# 第二人称主语（你出/你卖/你给我 → 说话人是买方；你买/你收/你要/你点/你拿 → 说话人是卖方）。
_SPOT_DIR_YOU_SELL_RE = re.compile(r'(?:你|您)们?(?:这边|那边)?(?:还|再|也|能|可以|愿意)?\s*(?:出|卖|给我)')

_SPOT_DIR_YOU_BUY_RE = re.compile(r'(?:你|您)们?(?:这边|那边)?(?:还|再|也|能|可以|愿意)?\s*(?:买|收|要|点|拿)')

_SPOT_DIR_BID_RE = re.compile(r'(?<![A-Za-z])(?:bid|tkn|taken)(?![A-Za-z])|买|收|点|要|拿|给我', re.I)

_SPOT_DIR_OFR_RE = re.compile(r'(?<![A-Za-z])(?:ofr|offer|gvn|given)(?![A-Za-z])|卖|出|给(?!我)', re.I)

def _spot_dir_bond_year_pat() -> str:
    yy = datetime.now(timezone(timedelta(hours=8))).date().year % 100
    upper = min(99, max(11, yy + 2))
    return '(?:' + '|'.join(f'{y:02d}' for y in range(upper, 10, -1)) + ')'


_SPOT_DIR_BOND_FALLBACK_RE = re.compile(
    r'(?<![0-9A-Za-z.])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9A-Za-z])'
    r'|(?<![0-9A-Za-z.])' + _spot_dir_bond_year_pat() + r'[\u4e00-\u9fffA-Za-z]{2,14}?\d{1,4}[A-Z]{0,3}(?![0-9.%])'
    r'|(?<![0-9A-Za-z.])(?:0[1-9]|10)(?:(?:附息|记账式|特别)?国债|国开(?:债|福)?|农发(?:债)?|进出口(?:债)?)\d{1,3}[A-Z]?(?![0-9.%])',
    re.I,
)


def _spot_self_direction_cues(text, engine=None, *, bond_names=(), bond_codes=()) -> tuple[bool, bool]:
    """说话人自身视角的 (买入线索, 卖出线索)。券名里的「进出」「收益」等不算方向；
    第二人称主语的动作翻转极性（「你出吗」= 说话人要买）。对手发来时由调用方再按我方视角翻转。"""
    s = str(text or '')
    eng = engine if isinstance(engine, dict) else {}
    for lit in sorted({str(x).strip() for x in (*bond_names, *bond_codes) if x and str(x).strip()}, key=len, reverse=True):
        s = s.replace(lit, ' ')
    for key in ('BOND_CODE_FULL_RE', 'NEW_BOND_NAME_RE'):
        pat = eng.get(key)
        if pat is not None and hasattr(pat, 'sub'):
            s = pat.sub(' ', s)
    s = _SPOT_DIR_BOND_FALLBACK_RE.sub(' ', s)
    s = _SPOT_DIR_NON_CUE_RE.sub(' ', s)
    s = re.sub(r'([买卖收出要点拿])不\1', r'\1', s)  # 「A不A」疑问只算一次动作（你买不买 = 你买）
    you_sell = bool(_SPOT_DIR_YOU_SELL_RE.search(s))
    you_buy = bool(_SPOT_DIR_YOU_BUY_RE.search(s))
    s = _SPOT_DIR_YOU_SELL_RE.sub(' ', s)
    s = _SPOT_DIR_YOU_BUY_RE.sub(' ', s)
    bid = bool(_SPOT_DIR_BID_RE.search(s)) or you_sell
    ofr = bool(_SPOT_DIR_OFR_RE.search(s)) or you_buy
    return bid, ofr


def _compact_spot_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, allow_nan=False, separators=(',', ':'))


def _spot_target_line(text, fields):
    """多行消息必须在本询价唯一被点名的行内核验，单行也不能借另一只券的代码。"""
    lines = [s.strip() for s in text.splitlines() if s.strip()]
    name = fields.get('bond_name') or ''
    code = str(fields.get('bond_code') or '').split('.')[0]
    if len(lines) > 1:
        lines = [line for line in lines if (name and name in line) or (
            code and re.search(r'(?<!\d)' + re.escape(code) + r'(?!\d)', line))]
    if len(lines) != 1:
        return ''
    line = lines[0]
    codes = set(re.findall(r'(?<![\d.])(\d{6,9})(?!\d)', line))
    if len(codes) > 1 or (code and codes and code not in codes):
        return ''
    return line


def _strip_anchor_aliases_copy(state: dict) -> dict:
    """传输副本瘦身：剥离可由规范券码/券名重建的 bond_anchors.aliases 与空值，避免 90+ 券行情撑爆外层预览。"""
    slim = copy.deepcopy(state)
    anchors = slim.get('bond_anchors')
    if isinstance(anchors, dict):
        compact_anchors = {}
        for k, a in anchors.items():
            if isinstance(a, dict):
                compact_anchors[k] = {
                    ak: av for ak, av in a.items()
                    if ak != 'aliases' and av is not None and av != []
                }
            else:
                compact_anchors[k] = a
        slim['bond_anchors'] = compact_anchors
    return slim


def _ensure_state_under_limit(state: dict, current_mid: str | None = None, max_chars: int = 72000) -> str:
    s_json = _compact_spot_json(state)
    if len(s_json) <= max_chars:
        return s_json
    e = _spot_engine()
    # 末轮已经应用了业务窗口。模型分支传入上一轮快照时不能再按当前轮淘汰一次。
    keep_ids = set((state.get('message_quote_links') or {}).get(current_mid) or ())
    protected = e.get('_compaction_protected_deal_ids')
    if protected is not None:
        keep_ids.update(protected(state))
    keep_sources = {current_mid} if current_mid else ()
    try:
        return pack_workflow_object(
            state, 'state', max_chars, keep_ids=keep_ids, keep_sources=keep_sources,
        )
    except ValueError as exc:
        if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
            raise
    # 90+ 券批量行情等场景外层预览被 bond_anchors.aliases 或大批 keep_ids 撑大时，先瘦身锚点预览再收窄外层索引（归档内仍全量保留）。
    slim = _strip_anchor_aliases_copy(state)
    hot_ids = {
        str(state[k]) for k in ('focus_inquiry_id', 'focus_quote_id', 'active_fuzzy_inquiry_id', 'pending_deal_amend_id', 'amendment_receipt_id')
        if state.get(k)
    }
    for cand_ids in (keep_ids, hot_ids):
        try:
            return pack_workflow_object(
                slim, 'state', max_chars, keep_ids=cand_ids, keep_sources=keep_sources,
            )
        except ValueError as exc:
            if str(exc) != 'WORKFLOW_STATE_TOO_LARGE':
                raise
    compactor = e.get('_compact_spot_state')
    if compactor is not None:
        copy_for_wire = copy.deepcopy(state)
        compactor(copy_for_wire, current_mid=current_mid, max_chars=min(max_chars, 70000))
        s_json = _compact_spot_json(copy_for_wire)
    if len(s_json) > max_chars:
        raise ValueError('SPOT_ACTIVE_STATE_TOO_LARGE')
    return s_json


def _spot_extractors():
    if 'extract_bilateral_side_flags' in globals() and 'broker_id' in globals():
        return globals()
    from huaxia import money_brokers
    from huaxia.bond_parser import extractors
    merged = {}
    merged.update(vars(money_brokers))
    merged.update(vars(extractors))
    return merged


_SPOT_P_VOL_CLEAN_RE = re.compile(r'(?<=[0-9万亿千万kwKWeeEdD])[Pp]+(?=$|[\s*+/])')

_SPOT_SINGLE_P_VOL_RE = re.compile(
    r'(?<![0-9A-Za-z.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)?[Pp]+\*?(?![A-Za-z0-9.])',
    re.I,
)


def _spot_extract_p_divided_volumes(
    ev_text: str,
    *,
    bond_code: str | None = None,
    bond_name: str | None = None,
) -> tuple[float | None, float | None, float | None]:
    """在 Dify 工作流内部统一提取带 `P` 拆分后缀的数量（如 `3000P/5000`、`2kP`），消除宿主重复正则。"""
    work = str(ev_text or '')
    if not work or ('p' not in work.lower()):
        return None, None, None
    e = _spot_engine()
    parse_vol = e.get('parse_volume_expr')
    if parse_vol is None:
        return None, None, None
    work = re.sub(r'(?:中债|中证|估值|行权/到期)[^\s]*', ' ', work)
    work = re.sub(r'\b\d{6,9}\.(?:IB|SH|SZ|BJ)\b', ' ', work, flags=re.I)
    if bond_code:
        work = work.replace(str(bond_code), ' ')
    if bond_name:
        work = work.replace(str(bond_name), ' ')

    def _clean_p(tok: str) -> str:
        return _SPOT_P_VOL_CLEAN_RE.sub('', str(tok or '').strip())

    for pm in re.finditer(r'([^\s/]+)\s*/\s*([^\s/]+)', work):
        raw_l, raw_r = pm.group(1), pm.group(2)
        if 'p' not in raw_l.lower() and 'p' not in raw_r.lower():
            continue
        lv, _ = parse_vol(_clean_p(raw_l))
        rv, _ = parse_vol(_clean_p(raw_r))
        if lv is not None or rv is not None:
            return lv, rv, (rv if rv is not None else lv)

    if work.count('/') == 1:
        left_seg, right_seg = work.split('/', 1)
        lm = _SPOT_SINGLE_P_VOL_RE.search(left_seg)
        rm = _SPOT_SINGLE_P_VOL_RE.search(right_seg)
        lv = parse_vol(_clean_p(lm.group(0)))[0] if lm else None
        rv = parse_vol(_clean_p(rm.group(0)))[0] if rm else None
        if lv is not None or rv is not None:
            return lv, rv, (rv if rv is not None else lv)

    sm = _SPOT_SINGLE_P_VOL_RE.search(work)
    if sm:
        sv, _ = parse_vol(_clean_p(sm.group(0)))
        if sv is not None:
            return None, None, sv
    return None, None, None


def _build_spot_entity_lookup_requests(
    result_with_state: dict,
    message: dict | None = None,
    llm_hints: list[dict] | None = None,
) -> list[dict]:
    """在 Dify 现券工作流内部生成按业务阶段和形态裁剪后的 ES 批量查询请求清单。"""
    if result_with_state.get('message_intents') == ['DUPLICATE_IGNORED']:
        return []
    ext = _spot_extractors()
    broker_label_fn = ext.get('broker_label_id')
    reqs: list[dict] = []
    seen: set[tuple] = set()

    def _add_bond(ref: str, role: str, fields: dict) -> None:
        if not isinstance(fields, dict):
            return
        code = str(fields.get('bond_code') or '').strip()
        market = str(fields.get('market') or '').strip()
        name = str(fields.get('bond_name') or fields.get('bond_name_raw') or '').strip()
        if not code and not name:
            return
        dkey = ('bond', code, market, name, role)
        if dkey in seen:
            return
        seen.add(dkey)
        reqs.append({
            'ref': ref,
            'role': role,
            'raw_text': (f'{code}.{market}' if code and market and '.' not in code else code) or name,
            'code': code,
            'market': market,
            'name': name,
            'entity_types': ['bond'],
        })

    def _add_party(ref: str, role: str, raw_val: str) -> None:
        s = str(raw_val or '').strip()
        if not s or (broker_label_fn and broker_label_fn(s)):
            return
        kind = slot_entity_type(role)
        if not kind:
            return
        dkey = ('party', ref, role, s)
        if dkey in seen:
            return
        seen.add(dkey)
        reqs.append({
            'ref': ref,
            'role': role,
            'raw_text': s,
            'entity_types': [kind],
        })

    analysis = result_with_state.get('message_analysis') or {}
    if analysis.get('primary_intent') == 'BOND_INFO':
        for idx, mf in enumerate(analysis.get('bond_mentions') or [], 1):
            _add_bond(f'bond-{idx}', 'mentioned_bond', mf)
    else:
        represented = {}
        if analysis.get('quote_scope') == 'directed':
            targets = set(analysis.get('target_inquiry_ids') or ())
            for inquiry in result_with_state.get('current_results') or ():
                f = inquiry.get('fields') or {}
                qid = f.get('counter_market_quote_id')
                if (inquiry.get('inquiry_id') in targets and qid and qid in (inquiry.get('related_quote_ids') or ())
                        and f.get('counter_market_source_message_id') == result_with_state.get('message_id')):
                    represented[qid] = f
        for idx, q in enumerate(result_with_state.get('quote_results') or [], 1):
            if isinstance(q, dict):
                linked = represented.get(q.get('quote_id'))
                if linked and all(linked.get(k) == (q.get('fields') or {}).get(k)
                                  for k in ('bond_code', 'market', 'bond_name')):
                    continue
                _add_bond(str(q.get('quote_id') or f'sq-{idx}'), 'quote_bond', q.get('fields') or {})
        for idx, inq in enumerate(result_with_state.get('current_results') or [], 1):
            if isinstance(inq, dict):
                inf = inq.get('fields') or {}
                iid = str(inq.get('inquiry_id') or f'inquiry-{idx}')
                _add_bond(iid, 'inquiry_bond', inf)
                if inf.get('our_account_raw'):
                    _add_party(f'{iid}#our_account', 'our_account', str(inf['our_account_raw']))
                _add_party(f'{iid}#counterparty', 'counterparty_institution', counterparty_org_text(inf))
        for idx, d in enumerate(result_with_state.get('deal_results') or [], 1):
            if isinstance(d, dict):
                df = d.get('fields') or {}
                did = str(d.get('deal_id') or f'deal-{idx}')
                _add_bond(did, 'deal_bond', df)
                _add_party(f'{did}#counterparty', 'counterparty_institution', counterparty_org_text(df))
                evidence = d.get('product_evidence') or {}
                our_account = ((evidence.get('our_account_raw') or {}).get('raw_token')
                               or df.get('our_account_raw'))
                if our_account:
                    _add_party(f'{did}#our_party', 'our_account', str(our_account))

    raw_text = str((message or {}).get('raw_text') or '')
    # 模型建议不具有账户归属证据，不能扩展正式查询范围。
    for idx, hint in enumerate(llm_hints or [], 1):
        if not isinstance(hint, dict):
            continue
        htxt = str(hint.get('text') or '').strip()
        htypes = ['bond'] if hint.get('entity_types') == ['bond'] else []
        if not htxt or not htypes or (raw_text and htxt not in raw_text):
            continue
        if broker_label_fn and broker_label_fn(htxt):
            continue
        dkey = ('hint', htxt, tuple(sorted(htypes)))
        if dkey in seen:
            continue
        seen.add(dkey)
        req_item = {
            'ref': f'llm-hint-{idx}',
            'role': 'llm_hint',
            'raw_text': htxt,
            'entity_types': htypes,
        }
        if htypes == ['bond']:
            bm = re.fullmatch(r'([0-9]{6,12})(?:\.([A-Za-z]{2,4}))?', htxt)
            if bm:
                req_item['code'] = bm.group(1)
                if bm.group(2):
                    req_item['market'] = bm.group(2).upper()
            else:
                req_item['name'] = htxt
        reqs.append(req_item)
    return reqs


def _effective_workflow_direction(message: dict, state: dict | None = None) -> str:
    """DIR-P0-2/P0-3：与上下文引擎共用同一方向口径，缺省 message_direction 一律按统一规则归一，不再默落 'sent'。"""
    e = _spot_engine()
    prof = extract_identity_profile(message, state)
    resolver = e.get('_resolve_effective_message_direction')
    if callable(resolver):
        return resolver(message, prof)[0]
    raw_dir = message.get('message_direction')
    if raw_dir in ('sent', 'received'):
        return raw_dir
    d, _ = resolve_sender_party(
        sender_id=message.get('sender_id'),
        sender_name=message.get('sender_name'),
        sender_org=message.get('sender_org') or message.get('sender_institution'),
        self_id=message.get('self_id'),
        raw_role=message.get('sender_party_role') or message.get('role_raw'),
        our_party=message.get('our_party'),
        counterparty=message.get('counterparty_name'),
        profile=prof,
    )
    return d if d in ('sent', 'received') else 'received'


def _norm_bname_key(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|【[^【】]*】|BC$', '', str(name or '')).strip().upper()


def _resolve_our_direction_for_quote(
    qf: dict,
    quote_obj: dict,
    *,
    state: dict,
    message: dict,
) -> str:
    """为批量行情匹配我方已确立的交易方向（不从对手盘口买/卖边反向伪造我方方向）：
    1. 同券在谈询价单（按代码或规范化简称匹配）的 `our_direction`；
    2. 关联父模糊询盘 `parent_fuzzy_inquiry_id` 的 `our_direction`；
    3. 当前消息明示的本方方向；
    若我方尚无方向，返回 ""，遵循《14-森浦Quebee三接口适配.md》“我方还没有方向时，行情不发，只在内部保留盘口”。
    """
    split_code_market = _spot_engine()['split_code_market']
    q_security = str(qf.get('security_id') or qf.get('bond_code') or '')
    q_code, q_suffix = split_code_market(q_security)
    q_market = qf.get('market') or (q_suffix if '.' in q_security else None)
    q_nk = _norm_bname_key(qf.get('symbol') or qf.get('bond_name'))

    active_dirs: set[str] = set()
    previous_bond = ''
    for inq in state.get('inquiries') or []:
        if not isinstance(inq, dict) or inq.get('status') in ('cancelled', 'expired'):
            continue
        inf = inq.get('fields') or {}
        od = str(inf.get('our_direction') or '').strip().lower()
        if od not in ('bid', 'ofr') or inf.get('our_direction_source') == 'default_bid':
            continue
        security = str(inf.get('security_id') or inf.get('bond_code') or '')
        ic, suffix = split_code_market(security)
        market = inf.get('market') or (suffix if '.' in security else None)
        ink = _norm_bname_key(inf.get('symbol') or inf.get('bond_name'))
        same = (q_code == ic) if q_code and ic else bool(q_nk and ink and q_nk == ink)
        if same and q_market and market and q_market != market:
            continue
        # 已匹配且等待成交确认的询价也只与本券有关，不能成为其他券的方向。
        if inq.get('status') == 'matched' or _spot_engine()['_is_focus_closed'](state, inq):
            if same and not previous_bond:
                previous_bond = od
            continue
        if same:
            active_dirs.add(od)
    if active_dirs:
        return next(iter(active_dirs)) if len(active_dirs) == 1 else ''

    pfid = str(quote_obj.get('parent_fuzzy_inquiry_id') or '').strip()
    for fz in state.get('fuzzy_inquiries') or []:
        if not isinstance(fz, dict) or fz.get('status') in ('cancelled', 'expired'):
            continue
        f_od = str((fz.get('fields') or {}).get('our_direction') or '').strip().lower()
        if f_od in ('bid', 'ofr'):
            if pfid and str(fz.get('fuzzy_inquiry_id') or '') == pfid:
                return f_od

    if previous_bond:
        return previous_bond

    explicit_our = str(message.get('our_direction') or '').strip().lower()
    if explicit_our in ('bid', 'ofr'):
        return explicit_our
    return ''


def _spot_deal_trade_time(deal, state, settlement, message_time):
    """成交时间固定于首笔，清算日采用本笔最后一次明确清算的结果，消息时间保持原样。"""
    source = (state.get('sources') or {}).get(deal.get('source_message_id')) or {}
    day = deal.get('trade_day')
    if day and day != '1970-01-01':
        settlement['trade_date'] = day.replace('-', '')
        delivery = (deal.get('fields') or {}).get('delivery_date')
        if delivery and re.fullmatch(r'\d{4}-\d{2}-\d{2}', str(delivery)):
            settlement['settl_date'] = delivery.replace('-', '')
    return deal.get('trade_time') or source.get('message_time') or message_time


def _apply_spot_canonical_enrichment(result_with_state: dict, message: dict) -> dict:
    """在现券 Dify 工作流内部完成统一语义字段抽取（星标、P 拆分与量、OCO、暗盘、行权、价格类型、清算速度、经纪商码），
    确保所有解析规则收敛于 Dify 工作流，宿主仅做 ES 主数据补齐与只读序列化。"""
    if (result_with_state.get('processing_status') == 'security_blocked'
            or result_with_state.get('message_intents') == ['DUPLICATE_IGNORED']
            or (result_with_state.get('message_analysis') or {}).get('ignored_reason')):
        return result_with_state
    if message.get('business_ranges'):
        result_with_state.setdefault('message_analysis', {})['business_ranges'] = message['business_ranges']
    ext = _spot_extractors()
    raw_text = str(message.get('raw_text') or '')
    msg_time = message.get('message_time')
    state = result_with_state.get('state') if isinstance(result_with_state.get('state'), dict) else {}
    msg_dir = _effective_workflow_direction(message, state)
    cp_name = str(message.get('counterparty_name') or '')
    sender_name = str(message.get('sender_name') or '')
    intents = list(result_with_state.get('message_intents') or [])

    global_oco = ext['extract_oco_flag'](raw_text)
    q_list = result_with_state.get('quote_results') or []
    if global_oco != '0' and len(q_list) > 1:
        first_line = raw_text.strip().split('\n', 1)[0]
        if any(ext['extract_oco_flag'](q.get('evidence_text')) != '0' for q in q_list if isinstance(q, dict)):
            global_oco = ext['extract_oco_flag'](first_line) if not re.search(r'\d', first_line) else '0'
    global_private = ext['extract_private_quote_flag'](raw_text)
    global_conds = ext['extract_trade_conditions'](raw_text)
    global_broker_id = ext['extract_broker_comp_id'](raw_text, counterparty_name=cp_name, sender_name=sender_name)

    for q in q_list:
        if not isinstance(q, dict):
            continue
        qf = q.setdefault('fields', {})
        ev_text = str(q.get('evidence_text') or qf.get('evidence_text') or raw_text)
        side_flags = ext['extract_bilateral_side_flags'](ev_text, quote_side=qf.get('quote_side'))
        p_bid_vol, p_ofr_vol, p_single_vol = _spot_extract_p_divided_volumes(
            ev_text, bond_code=qf.get('bond_code'), bond_name=qf.get('bond_name'),
        )
        if qf.get('bid_volume_wan') is None and p_bid_vol is not None:
            qf['bid_volume_wan'] = p_bid_vol
            qf['bid_volume_parts_wan'] = [p_bid_vol]
        if qf.get('ofr_volume_wan') is None and p_ofr_vol is not None:
            qf['ofr_volume_wan'] = p_ofr_vol
            qf['ofr_volume_parts_wan'] = [p_ofr_vol]
        if p_single_vol is not None and qf.get('bid_volume_wan') is None and qf.get('ofr_volume_wan') is None:
            if qf.get('quote_side') == 'bid':
                qf['bid_volume_wan'] = p_single_vol
                qf['bid_volume_parts_wan'] = [p_single_vol]
            elif qf.get('quote_side') == 'ofr':
                qf['ofr_volume_wan'] = p_single_vol
                qf['ofr_volume_parts_wan'] = [p_single_vol]
        if qf.get('volume_wan') is None:
            qf['volume_wan'] = (
                qf.get('ofr_volume_wan') if qf.get('ofr_volume_wan') is not None
                else (qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else p_single_vol)
            )
        seg_oco = ext['extract_oco_flag'](ev_text)
        oco_val = seg_oco if seg_oco != '0' else global_oco
        seg_priv = ext['extract_private_quote_flag'](ev_text)
        priv_val = 'Y' if (seg_priv == 'Y' or global_private == 'Y' or '暗盘' in (qf.get('tags') or ())) else 'N'

        typed = qf.get('market_prices') or {}
        if typed:
            one = next(iter(typed.values())) if len(typed) == 1 else {}
            p_type = {'N': '1', 'F': '2', 'Y': '3'}.get(one.get('kind'), '')
            p_str = ext['format_quebee_number'](one.get('value')) if p_type else ''
        else:
            p_type, p_str, _ = ext['extract_price_type_and_value'](
                ev_text,
                yield_pct=qf.get('yield_pct')
                if qf.get('yield_pct') is not None
                else (qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else qf.get('bid_yield_pct')),
                net_price=qf.get('net_price'),
                full_price=qf.get('full_price'),
            )
        y_type = ext['extract_yield_type'](ev_text, price_type=p_type)
        settl = ext['extract_settlement_quebee'](qf.get('settlement_raw'), ev_text, msg_time)
        conds = ext['extract_trade_conditions'](ev_text)
        for ck, cv in global_conds.items():
            if not conds.get(ck) and cv:
                conds[ck] = cv
        b_id = ext['broker_id'](qf, ev_text, raw_text) or global_broker_id
        direction = _resolve_our_direction_for_quote(qf, q, state=state, message=message)
        qf.update({
            'side_code': ext['extract_quebee_side'](direction, ev_text, is_market_quote=True),
            'security_type': ext['extract_security_type'](
                qf.get('bond_code'), qf.get('bond_name'), raw_text=ev_text, counterparty_name=cp_name,
            ),
            'on_behalf_of_comp_id': b_id,
            'price_type': p_type,
            'price_str': p_str,
            'yield_type': y_type,
            'bargain_flag': side_flags['bargain_flag'],
            'bid_bargain_flag': side_flags['bid_bargain_flag'],
            'ofr_bargain_flag': side_flags['ofr_bargain_flag'],
            'quote_divided_flag': side_flags['quote_divided_flag'],
            'bid_quote_divided_flag': side_flags['bid_quote_divided_flag'],
            'ofr_quote_divided_flag': side_flags['ofr_quote_divided_flag'],
            'oco_flag': oco_val,
            'private_quote': priv_val,
            'trade_date': settl['trade_date'],
            'settl_type': settl['settl_type'],
            'settl_date': settl['settl_date'],
            'clear_speed': settl['clear_speed'],
            'exchange': conds['exchange'],
            'whole': conds['whole'],
            'continuation': conds['continuation'],
            'refund': conds['refund'],
            'refund_num': conds['refund_num'],
            'market_maker': conds['market'],
        })

    mid = str(message.get('message_id') or '')
    t_inqs = set((result_with_state.get('message_analysis') or {}).get('target_inquiry_ids') or [])

    touched = [
        item for item in state.get('inquiries') or []
        if (item.get('inquiry_id') in t_inqs or mid in (item.get('updated_message_id'), item.get('created_message_id')))
    ]
    multiple = len(t_inqs) > 1 or len(touched) > 1 or len(q_list) > 1
    inq_sources = {}
    is_bulk_bondless = False
    if multiple:
        # 多券消息只有本券的独立证据段可以补协议字段。不能从别的询价抽净价、行权或清算。
        fragments = re.split(r'[\r\n;；]+', raw_text)
        for part in fragments:
            matched = []
            for item in touched:
                fields = item.get('fields') or {}
                code = str(fields.get('bond_code') or '').split('.')[0]
                name = str(fields.get('bond_name') or '')
                if ((code and re.search(r'(?<!\d)' + re.escape(code) + r'(?!\d)', part))
                        or (name and name in part)):
                    matched.append(item.get('inquiry_id'))
            if len(matched) == 1:
                inq_sources.setdefault(matched[0], []).append(part)
        # 无点名券码/券名的批量统一指令（如「都要了 tkn」「都要了 行权」）作用于全部触达询价。
        bond_mentions = (result_with_state.get('message_analysis') or {}).get('bond_mentions') or []
        if not inq_sources and not q_list and not bond_mentions and not re.search(r'(?<!\d)\d{6,9}(?!\d)', raw_text):
            is_bulk_bondless = True

    def _enrich_inq(inq_obj: dict, *, compact_state: bool = False) -> None:
        iid = str(inq_obj.get('inquiry_id') or '')
        inf = inq_obj.setdefault('fields', {})
        is_touched = (
            iid in t_inqs
            or str(inq_obj.get('updated_message_id') or '') == mid
            or str(inq_obj.get('created_message_id') or '') == mid
        )
        src_text = raw_text if is_touched else ''
        if multiple and is_touched and not is_bulk_bondless:
            src_text = ' '.join(inq_sources.get(iid, ()))
        if is_touched and msg_dir == 'sent' and inf.get('volume_wan') is None:
            _, _, p_inq_vol = _spot_extract_p_divided_volumes(
                src_text, bond_code=inf.get('bond_code'), bond_name=inf.get('bond_name'),
            )
            if p_inq_vol is not None:
                inf['volume_wan'] = p_inq_vol
                if inf.get('orig_volume_wan') is None:
                    inf['orig_volume_wan'] = p_inq_vol
        p_type, p_str, _ = ext['extract_price_type_and_value'](
            src_text if msg_dir == 'sent' else '',
            yield_pct=inf.get('yield_pct'),
            net_price=inf.get('net_price'),
            full_price=inf.get('full_price'),
            price_form=inf.get('our_price_form'),
        )
        if is_touched or 'yield_type' not in inf:
            if is_touched and src_text:
                yt = ext['extract_yield_type'](src_text, price_type=p_type)
                if inf.get('exercise_flag') == '行权' and '到期' not in src_text and yt in ('', 'MATURITY'):
                    yt = 'EXERCISE'
                inf['yield_type'] = yt
            else:
                inf['yield_type'] = 'EXERCISE' if inf.get('exercise_flag') == '行权' else ('MATURITY' if p_type == '3' else '')
        if is_touched or 'bargain_flag' not in inf:
            inf['bargain_flag'] = ext['extract_bargain_flag'](src_text) if is_touched else inf.get('bargain_flag', '0')
        if is_touched or 'quote_divided_flag' not in inf:
            inf['quote_divided_flag'] = ext['extract_quote_divided_flag'](src_text) if is_touched else inf.get('quote_divided_flag', 'N')
        if is_touched or 'oco_flag' not in inf:
            new_oco = global_oco if is_touched else '0'
            inf['oco_flag'] = new_oco if (is_touched and (new_oco != '0' or 'oco_flag' not in inf)) else inf.get('oco_flag', '0')
        if is_touched or 'private_quote' not in inf:
            if is_touched and global_private == 'Y':
                inf['private_quote'] = 'Y'
            else:
                inf.setdefault('private_quote', 'N')
        b_id = inf.get('on_behalf_of_comp_id', '')
        if is_touched:
            b_id = ext['extract_broker_comp_id'](
                src_text, counterparty_name=cp_name, sender_name=sender_name, broker_raw=inf.get('broker_raw'),
            ) or b_id
        inf['on_behalf_of_comp_id'] = b_id
        if is_touched or not compact_state:
            inf['security_type'] = inf.get('security_type') or ext['extract_security_type'](
                inf.get('bond_code'), inf.get('bond_name'), raw_text=src_text, counterparty_name=cp_name,
            )
        # 已撤单不再出现在 current_results。该轮需在原询价上保留撤销报文所用的协议字段。
        if compact_state and not (is_touched and (
                'price_type' in inf or 'side_code' in inf or inq_obj.get('status') == 'cancelled')):
            return
        settl = ext['extract_settlement_quebee'](inf.get('settlement_raw'), src_text, msg_time)
        conds = ext['extract_trade_conditions'](src_text)
        for ck in ('exchange', 'whole', 'continuation', 'refund', 'refund_num', 'market'):
            if conds.get(ck):
                inf[f'quebee_{ck}'] = conds[ck]
            else:
                inf.setdefault(f'quebee_{ck}', '')
        side_code = ext['extract_quebee_side'](
            None if inf.get('our_direction_source') == 'default_bid' else inf.get('our_direction'),
            src_text, intents=intents if is_touched else (),
            message_direction=msg_dir, is_market_quote=False, is_deal=False,
        )
        inf.update({
            'price_type': p_type,
            'our_price_str': p_str,
            'side_code': side_code,
            'trade_date': settl['trade_date'],
            'settl_type': settl['settl_type'],
            'settl_date': settl['settl_date'],
            'clear_speed': settl['clear_speed'],
        })

    for lst_key in ('current_results', 'final_results'):
        for inq in result_with_state.get(lst_key) or []:
            if isinstance(inq, dict) and inq.get('inquiry_id'):
                _enrich_inq(inq, compact_state=False)
    for inq in (state.get('inquiries') or []):
        if isinstance(inq, dict) and inq.get('inquiry_id'):
            _enrich_inq(inq, compact_state=True)

    for d in result_with_state.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        df = d.setdefault('fields', {})
        ev_text = str(d.get('evidence_text') or df.get('evidence_text') or raw_text)
        p_type, p_str, y_str = ext['extract_price_type_and_value'](
            ev_text,
            yield_pct=df.get('yield_pct'),
            net_price=df.get('net_price'),
            full_price=df.get('full_price'),
            price_form=df.get('price_form'),
        )
        y_type = {'行权': 'EXERCISE', '到期': 'MATURITY'}.get(df.get('exercise_flag'))
        if not y_type:
            y_type = ext['extract_yield_type'](ev_text, price_type=p_type)
        settl = ext['extract_settlement_quebee'](df.get('settlement_raw') or df.get('clearing_time'), ev_text, msg_time)
        trade_time = _spot_deal_trade_time(d, state, settl, msg_time)
        # 改户、改量时证据原文仍是原成交单，实际户名以当前成交字段为准。
        direction = df.get('our_direction')
        mine = df.get('buyer_raw') if direction == 'bid' else df.get('seller_raw') if direction == 'ofr' else None
        other = df.get('seller_raw') if direction == 'bid' else df.get('buyer_raw') if direction == 'ofr' else None
        df['party_name'] = df.get('our_account_raw') or mine or ''
        df['counter_party_name'] = df.get('counterparty_account_raw') or df.get('counterparty_name') or other or ''
        side_code = ext['extract_quebee_side'](
            df.get('our_direction'), ev_text, intents=intents, message_direction=msg_dir, is_deal=True,
        )
        df.update({
            'price_type': p_type,
            'price_str': p_str,
            'yield_str': y_str,
            'yield_type': y_type,
            'side_code': side_code,
            'trade_date': settl['trade_date'],
            'settl_type': settl['settl_type'],
            'settl_date': settl['settl_date'],
            'transact_time': ext['format_transact_time_ms'](trade_time),
            'bargain_flag': ext['extract_bargain_flag'](ev_text),
            'quote_divided_flag': ext['extract_quote_divided_flag'](ev_text),
            'oco_flag': ext['extract_oco_flag'](ev_text),
            'private_quote': ext['extract_private_quote_flag'](ev_text),
        })

    result_with_state['quebee_fields_canonical'] = True
    # 即使本轮没有业务行也返回空数组，防止不同入口据原文重新判断。
    row_builder = globals().get('build_bond_business_rows')
    if row_builder is None:
        from huaxia.bond_parser.business_view import build_bond_business_rows as row_builder
    result_with_state['business_rows'] = row_builder(
        result_with_state, message=message, review_flags=result_with_state.get('issues') or [],
    )
    return result_with_state


def _spot_output_pack(result_with_state: dict, *, candidate_event_count: int | None = None) -> dict:
    res = {k: v for k, v in result_with_state.items() if k != 'state'}
    state = result_with_state.get('state', {})
    mid_str = str(res.get('message_id') or '')
    res.setdefault('business_rows', [])
    if 'entity_lookup_requests' not in res:
        res['entity_lookup_requests'] = _build_spot_entity_lookup_requests(result_with_state)
    entity_lookup_requests_list = res.get('entity_lookup_requests') or []
    # 模型可选的类型建议只留在兼容输出里。不能让临时建议抢占正式实体的角色、
    # 标的或对手。没有业务请求时也显式返回 []，避免接收端用旁路列表回填。
    res['entity_lookup_requests'] = [
        item for item in entity_lookup_requests_list
        if isinstance(item, dict) and item.get('role') != 'llm_hint'
    ]
    state_json_str = _ensure_state_under_limit(state, current_mid=mid_str, max_chars=72000)

    # 业务结果包含已被其他列表引用的记录，不能为满足单字段预算截去头部档位。
    result_json_str = pack_workflow_object(res, 'result', 74999)
    analysis_detail = dict(res.get('message_analysis') or {})
    if candidate_event_count is not None:
        # 原始候选数量属于运行证据。主结果仅统计经仲裁后确实写入字段的事件。
        analysis_detail['llm_candidate_count'] = candidate_event_count
    return {
        'result_json': result_json_str,
        'state_json': state_json_str,
        'processing_status': res.get('processing_status', 'ok'),
        'quote_results_json': workflow_side_json(res.get('quote_results', [])),
        'current_results_json': workflow_side_json(res.get('current_results', [])),
        'amendment_results_json': workflow_side_json(res.get('amendment_results', [])),
        'deal_results_json': workflow_side_json(res.get('deal_results', [])),
        'business_records_json': workflow_side_json(res.get('business_records', [])),
        'message_analysis_json': workflow_side_json(analysis_detail),
        'entity_lookup_requests_json': workflow_side_json(entity_lookup_requests_list),
    }


def _security_spot_output(message: dict, state: dict, security: dict) -> dict:
    result = {
        'schema_version': 'spot-bond-context-1.0',
        'message_id': str(message.get('message_id', '')),
        'conversation_id': str(message.get('conversation_id', '')),
        'version': state.get('version', 0),
        'processing_status': 'security_blocked',
        'security': security,
        'message_intents': ['SECURITY_BLOCKED'],
        'message_analysis': {
            'primary_intent': 'SECURITY_BLOCKED',
            'intents': ['SECURITY_BLOCKED'],
            'target_inquiry_ids': [],
            'target_quote_ids': [],
            'attribution_level': 'NONE',
            'attribution_reason': '检测到提示词注入或非法控制字符，消息已安全隔离',
            'shorthand_recognitions': [],
            'quote_count_in_message': 0,
            'amendment_count_in_message': 0,
            'deal_count_in_message': 0,
            'needs_llm_fallback': False,
        },
        'message_items': [],
        'quote_results': [],
        'current_results': [],
        'final_results': [],
        'amendment_results': [],
        'deal_results': [],
        'business_records': [],
        'entity_lookup_requests': [],
        'changes': [],
        'issues': [{'message_id': str(message.get('message_id', '')), 'code': 'PROMPT_INPUT_BLOCKED'}],
        'state': state,
    }
    return _spot_output_pack(result)


_SpotMasterIndex = tuple[dict[str, set[tuple[str, str]]], dict[str, dict[str, str]], dict[tuple[str, str], dict[str, object]], list[dict]]


def _product_label_key(value):
    s = re.sub(r'[\s·._\-（）()]|(?:股份有限|有限责任|有限)公司|第(?=\d)', '', str(value or '')).upper()
    return re.sub(r'(?<=\d)号', '', s)


def _product_resolver(index, message, *, replay=False):
    """只在当前产品对应的跨度上按原始 ES 得分选主键。不同主键并列时保留待核。"""
    if not index or not index[3]:
        return None
    mid = str(message.get('message_id') or '')
    raw = str((message.get('source_raw_text') if message.get('business_ranges') else message.get('raw_text')) or '')

    def resolve(proof, field):
        if field != 'our_account_raw':
            return {}
        token = _product_label_key(proof['raw_token'])
        serials = re.findall(r'\d+[A-Z]*', token)
        hits = {}
        conflict = False
        for row in index[3]:
            if str(row.get('message_id') or ('' if replay else mid)) != mid:
                continue
            a, b = row.get('start'), row.get('end')
            if (type(a) is not int or type(b) is not int or not proof['start'] <= a < b <= proof['end']
                    or (row.get('text') and row['text'] != raw[a:b])):
                continue
            pid = str(row.get('primary_key') or row.get('entity_id') or '').strip()
            name = row.get('standard_name') or row.get('full_name') or row.get('name')
            if not pid or not isinstance(name, str) or not name.strip():
                continue
            canonical = _product_label_key(name)
            if serials and serials != re.findall(r'\d+[A-Z]*', canonical):
                continue
            aliases = [row.get('short_name'), row.get('matched_value')]
            if isinstance(row.get('aliases'), list):
                aliases.extend(row['aliases'])
            if token not in canonical and not any(_product_label_key(s) == token for s in aliases if isinstance(s, str)):
                continue
            if row.get('role') and row['role'] not in (field, field.removesuffix('_raw')):
                conflict = True
                continue
            score = row.get('es_score', row.get('_score', row.get('score')))
            if type(score) not in (float, int) or not 0 <= score < math.inf:
                continue
            if pid not in hits or score > hits[pid]['score']:
                hits[pid] = {'product_id': pid, 'standard_name': name.strip(), 'score': score,
                             'entity_type': row['entity_type'], 'match_source': 'es',
                             'matched_on': row.get('matched_on'), 'match_start': a, 'match_end': b}
        if not hits:
            return {'match_source': 'review'} if conflict else {}
        high = max(hit['score'] for hit in hits.values())
        top = [hit for hit in hits.values() if hit['score'] == high]
        return top[0] if len(top) == 1 else {'match_source': 'review', 'score': high}

    return resolve


def _unpack_master_data_field(master_data_json):
    if isinstance(master_data_json, str) and '_hx_archive_v1' in master_data_json:
        try:
            return loads_workflow_field(master_data_json, 'master_data')
        except ValueError:
            return loads_workflow_field(master_data_json, 'master')
    return master_data_json


def _build_master_data_index(master_data_json: str | list | dict) -> _SpotMasterIndex | None:
    """一次索引标准债券与独立的产品候选池，避免把产品主键当成券码。"""
    if not master_data_json:
        return None
    master_data_json = _unpack_master_data_field(master_data_json)
    master = json.loads(master_data_json) if isinstance(master_data_json, str) else master_data_json
    if isinstance(master, dict):
        raw_rows = master.get('records')
    elif isinstance(master, list):
        raw_rows = master
    else:
        return None
    raw_rows = raw_rows if isinstance(raw_rows, list) else []
    extra = master.get('product_candidates') if isinstance(master, dict) else None
    # 多个别名或跨度可以共同指向一个产品。先排除旧版本，再按本条证据筛选。
    product_rows = []
    latest_product = {}
    if not isinstance(master, dict) or master.get('product_status') != 'unavailable':
        for row in [*raw_rows, *(extra if isinstance(extra, list) else [])]:
            if not isinstance(row, dict) or row.get('entity_type') != 'plan':
                continue
            key = (row['entity_type'], str(row.get('entity_id') or row.get('primary_key') or ''))
            version = row.get('entity_version', row.get('version'))
            version = version if type(version) is int else 0
            latest_product[key] = max(latest_product.get(key, 0), version)
            product_rows.append((key, version, row))
    products = []
    for key, version, row in product_rows:
        if version != latest_product[key]:
            continue
        meta = row.get('metadata') if isinstance(row.get('metadata'), dict) else {}
        if all(v.get('reviewed') is not False and v.get('active') is not False
               and v.get('status') in (None, '', 'active') for v in (row, meta)):
            products.append(row)
    if not raw_rows and not products:
        return None

    # 若包含 entity_id 多版本记录，先选最高版本再校验审核与启用状态，防止停用/未审新版被旧版覆盖复活
    latest_by_eid: dict[str, dict] = {}
    unkeyed_rows: list[dict] = []
    for row in raw_rows:
        if not isinstance(row, dict) or row.get('entity_type') not in (None, '', 'bond'):
            continue
        eid = row.get('entity_id')
        if isinstance(eid, str) and eid.strip():
            ver = row.get('version', 0)
            ver_num = ver if (isinstance(ver, int) and not isinstance(ver, bool)) else 0
            prev = latest_by_eid.get(eid)
            prev_ver = prev.get('version', 0) if prev else -1
            prev_ver_num = prev_ver if (isinstance(prev_ver, int) and not isinstance(prev_ver, bool)) else 0
            if prev is None or ver_num >= prev_ver_num:
                latest_by_eid[eid] = row
        else:
            unkeyed_rows.append(row)

    e = _spot_engine()
    norm_name = lambda s: re.sub(r'\s+', '', str(s or '')).upper()
    by_name: dict[str, set[tuple[str, str]]] = {}
    by_code: dict[str, dict[str, str]] = {}
    by_meta: dict[tuple[str, str], dict[str, object]] = {}

    for row in [*unkeyed_rows, *latest_by_eid.values()]:
        if row.get('entity_type') not in (None, '', 'bond'):
            continue
        meta = row.get('metadata') if isinstance(row.get('metadata'), dict) else {}
        if row.get('reviewed') is False or meta.get('reviewed') is False:
            continue
        if row.get('active') is False or meta.get('active') is False:
            continue
        if row.get('status') not in (None, '', 'active') or meta.get('status') not in (None, '', 'active'):
            continue

        code = str(row.get('bond_code') or meta.get('bond_code') or '').strip()
        name = str(row.get('bond_name') or row.get('name') or '').strip()
        full_name = str(row.get('full_name') or meta.get('full_name') or '').strip()
        mkt = str(row.get('market') or meta.get('market') or '').strip().upper().lstrip('.')
        if '.' in code:
            code_part, suffix_mkt = code.split('.', 1)
            code = code_part.strip()
            suffix_mkt = suffix_mkt.strip().upper()
            if mkt and suffix_mkt and mkt != suffix_mkt:
                continue
            mkt = mkt or suffix_mkt
        if code and not mkt and 'infer_market' in e:
            mkt = e['infer_market'](code) or ''
        if not code:
            continue

        row_aliases = [
            alias.strip() for alias in (row.get('aliases') or meta.get('aliases') or [])
            if isinstance(alias, str) and alias.strip()
        ]
        candidate_labels = [lbl for lbl in (name, full_name, *row_aliases) if lbl]
        for label in candidate_labels:
            n_key = norm_name(label)
            if n_key:
                by_name.setdefault(n_key, set()).add((code, mkt))
        # 同码异市场保留独立身份。缺少市场的输入只能补入唯一匹配项。
        markets = by_code.setdefault(code, {})
        if not markets.get(mkt):
            markets[mkt] = name
        meta_entry = by_meta.setdefault((code, mkt), {'full_name': '', 'aliases': []})
        if full_name and not meta_entry['full_name']:
            meta_entry['full_name'] = full_name
        existing_aliases = meta_entry['aliases']
        for al in row_aliases:
            if al not in existing_aliases:
                existing_aliases.append(al)
    return (by_name, by_code, by_meta, products) if by_code or products else None


def _enrich_with_master_data(
    result_with_state: dict,
    master_data_json: str | list | dict,
    *,
    master_index: _SpotMasterIndex | None = None,
) -> dict:
    """若传入标准债券主数据快照，为仅有简称无代码的记录自动补齐标准券码与市场后缀。"""
    if result_with_state.get('message_intents') == ['DUPLICATE_IGNORED']:
        return result_with_state
    if master_index is None:
        master_index = _build_master_data_index(master_data_json)
    if not master_index:
        return result_with_state
    by_name, by_code = master_index[0], master_index[1]
    e = _spot_engine()
    norm_name = lambda s: re.sub(r'\s+', '', str(s or '')).upper()

    def fill_fields(f: dict, *, track_code=False) -> None:
        if not isinstance(f, dict):
            return
        code, _, suffix = str(f.get('bond_code') or '').strip().upper().partition('.')
        market = str(f.get('market') or '').strip().upper().lstrip('.')
        if suffix and market and suffix != market:
            return
        market = market or suffix
        n = norm_name(f.get('bond_name'))
        if code:
            candidates = [(code, m) for m in by_code.get(code, {})
                          if (not market or market == m) and (n not in by_name or (code, m) in by_name[n])]
        else:
            candidates = [(c, m) for c, m in by_name.get(n, ()) if not market or market == m]
        if len(candidates) != 1:
            return
        digits, mkt = candidates[0]
        if not code:
            f['bond_code'] = digits
            if track_code:
                f['bond_code_source'] = 'master'
        if mkt and not f.get('market'):
            f['market'] = mkt
        std_name = by_code[digits][mkt]
        if std_name and not f.get('bond_name'):
            f['bond_name'] = std_name

    for arr_key in ('quote_results', 'current_results', 'final_results', 'deal_results', 'business_records', 'message_items'):
        for item in result_with_state.get(arr_key, []):
            fill_fields(item.get('fields', {}))
    for bond in (result_with_state.get('message_analysis') or {}).get('bond_mentions') or ():
        fill_fields(bond)
    for am in result_with_state.get('amendment_results', []):
        if isinstance(am, dict) and not am.get('bond_code'):
            fill_fields(am)

    state = result_with_state.get('state', {})
    for arr_key in ('quotes', 'inquiries', 'deals'):
        for item in state.get(arr_key, []):
            fill_fields(item.get('fields', {}), track_code=arr_key != 'deals')

    anchors = state.get('bond_anchors')
    if isinstance(anchors, dict) and anchors:
        migrated_anchors: dict[str, dict] = {}
        for old_key, anc in list(anchors.items()):
            fill_fields(anc, track_code=True)
            clean_c = anc.get('bond_code')
            if clean_c and 'split_code_market' in e:
                clean_c, inferred_m = e['split_code_market'](str(clean_c))
                anc['bond_code'] = clean_c
                if inferred_m and not anc.get('market') and len(by_code.get(clean_c, {})) <= 1:
                    anc['market'] = inferred_m
            target_key = f'CODE:{clean_c}' if (clean_c and str(old_key).startswith('NAME:')) else old_key
            other = migrated_anchors.get(target_key) or anchors.get(target_key)
            if other and anc.get('market') and other.get('market') not in (None, '', anc['market']):
                target_key = f"CODE:{clean_c}.{anc['market']}"
            anc['bond_key'] = target_key
            if '_build_bond_aliases' in e:
                anc['aliases'] = e['_build_bond_aliases'](anc.get('bond_name'), anc.get('bond_code'), anc.get('market'))
            if 'classify_bond_category' in e:
                anc['category'] = e['classify_bond_category'](anc.get('bond_name'), anc.get('bond_code'))
            if target_key in migrated_anchors and migrated_anchors[target_key] is not anc:
                existing_anc = migrated_anchors[target_key]
                for ak, av in anc.items():
                    if av is not None and (
                        existing_anc.get(ak) is None
                        or ak in ('last_inquiry_id', 'last_quote_id', 'updated_message_id', 'turn_seq')
                    ):
                        existing_anc[ak] = av
                if '_build_bond_aliases' in e:
                    existing_anc['aliases'] = e['_build_bond_aliases'](
                        existing_anc.get('bond_name'), existing_anc.get('bond_code'), existing_anc.get('market')
                    )
            else:
                migrated_anchors[target_key] = anc
        state['bond_anchors'] = migrated_anchors
    return result_with_state
