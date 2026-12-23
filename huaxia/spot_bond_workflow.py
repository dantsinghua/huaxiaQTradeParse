"""现券（Spot Bond）多券上下文 Dify Workflow Python3 Code 节点适配器（纯标准库）。"""
from __future__ import annotations

import copy
import json
import math
import re

if 'message_scope' not in globals():
    from huaxia.message_scope import message_scope, scope_history, scope_reply, strip_media_placeholders

if 'pack_workflow_object' not in globals():
    from huaxia.workflow_wire import (
        loads_workflow_field, loads_workflow_object, pack_workflow_field, pack_workflow_object, workflow_side_json,
    )

if 'classify_institution_tier' not in globals():
    from huaxia.identity import (
        classify_institution_tier,
        counterparty_org_text,
        extract_identity_profile,
        resolve_sender_party,
        slot_entity_type,
    )


if 'prepare_reference' not in globals():
    from huaxia.spot_reference import add_reference_risk, prepare_reference

if 'bond_code_parts' not in globals():
    from huaxia.bond_identity import bond_code_parts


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
_SPOT_DIR_BOND_FALLBACK_RE = re.compile(
    r'(?<![0-9A-Za-z.])\d{6,9}(?:\.(?:IB|SH|SZ|BJ))?(?![0-9A-Za-z])'
    r'|(?<![0-9A-Za-z.])2[0-6][\u4e00-\u9fffA-Za-z]{2,14}?\d{1,4}[A-Z]{0,3}(?![0-9.%])',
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


def _unique_yield_evidence(value, text):
    """补收益率时排除日期、编号、未标单位的整数以及同句无法归属的多个价。"""
    engine = _spot_engine()
    # 被询侧的价只属于对方，即使直调合并节点，也不能把同一区间的数再填到本方。
    text = engine['_ASK_OFR_PRICE'].sub(' ', engine['_ASK_BID_PRICE'].sub(' ', text))
    text = engine['_PROTECTED_NUMBER'].sub(' ', text)
    spans, rejected = engine['amount_expression_spans'](text, domain='spot')
    if rejected:
        return False
    for a, b, *_ in reversed(spans):
        text = text[:a] + ' ' + text[b:]
    if not 0.3 <= value <= 15 or not _numeric_token_in_masked_text(value, text):
        return False
    rates = set()
    for match in re.finditer(r'(?<![\d.])(\d{1,2}(?:\.\d+)?)([ \t]*[%％])?(?![\d.])', text):
        number = match[1]
        if '.' not in number and not match[2]:
            continue
        if re.match(r'\s*(?:万|亿|号|年|月|日|天|[YyDdWwKk])', text[match.end():]):
            continue
        candidate = float(number)
        if 0.3 <= candidate <= 15:
            rates.add(candidate)
    return rates == {value}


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


def _is_spot_llm_enabled(message: dict) -> bool:
    raw = message.get('llm_enabled') if isinstance(message, dict) else None
    if raw is None:
        return True
    if isinstance(raw, bool):
        return raw
    if isinstance(raw, (int, float)):
        return bool(raw)
    return str(raw).strip().lower() not in ('0', 'false', 'no', 'off', 'disabled')


def _mask_spot_text_for_numeric_evidence(
    raw_text: str,
    state: dict,
    e: dict,
    *,
    analysis: dict | None = None,
    quote_results: list | None = None,
) -> str:
    """遮罩格式化行情行、已消费尾数简写、交割日期、期限、券码、时间戳、已知债券简称/别名及产品账户号，严防子串或已消费数字被误认作残余价量证据。"""
    norm_fn = e.get('norm_spot_text')
    s = norm_fn(raw_text) if norm_fn is not None else str(raw_text or '')
    if quote_results:
        parse_mq = e.get('parse_market_quotes')
        for q in quote_results:
            if not isinstance(q, dict):
                continue
            ev_txt = q.get('evidence_text') or (q.get('fields') or {}).get('evidence_text')
            if isinstance(ev_txt, str) and ev_txt.strip():
                norm_ev = norm_fn(ev_txt) if norm_fn is not None else ev_txt
                if norm_ev.strip():
                    s = s.replace(norm_ev.strip(), ' ')
        kept_lines: list[str] = []
        for ln in s.splitlines():
            ln_str = ln.strip()
            if not ln_str:
                kept_lines.append('')
                continue
            is_board_line = bool(re.search(r'中债|中证|(?<!中证)估值\s*[:：]|票面|久期\s*[:：]|发行(?:量|规模)', ln_str))
            if not is_board_line and callable(parse_mq):
                try:
                    mq_res = parse_mq(ln_str)
                    is_board_line = bool(mq_res[0]) if isinstance(mq_res, tuple) else bool(mq_res)
                except Exception:
                    is_board_line = False
            kept_lines.append(' ' if is_board_line else ln)
        s = '\n'.join(kept_lines)
    for regex_key in ('SETTLEMENT_DATE_TOKEN_RE', 'SETTLEMENT_TOKEN_RE', 'TENOR_TOKEN_RE', 'BOND_CODE_FULL_RE'):
        rx = e.get(regex_key)
        if rx is not None:
            s = rx.sub(' ', s)
    # 遮罩日期、时钟时间戳与长托管账号
    s = re.sub(r'\b\d{4}[-/]\d{1,2}[-/]\d{1,2}\b|\b\d{1,2}:\d{2}(?::\d{2})?\b|\b\d{10,16}\b', ' ', s)
    # 遮罩原文新提取债券代码/简称跨度（如 "24河钢股MTN001" 中的 24 与 001）
    extract_bond_fn = e.get('_extract_new_bond_from_line')
    if extract_bond_fn is not None:
        masked_lines = []
        for ln in s.splitlines():
            _, _, _, spans = extract_bond_fn(ln)
            # 同行并列多只券时，不能让后续券名里的期次落入模型补量或收益率证据。
            name_matches = e.get('_bond_name_matches')
            if name_matches and e.get('NEW_BOND_NAME_RE'):
                spans.extend(m.span() for m in name_matches(ln, e['NEW_BOND_NAME_RE']))
            chars = list(ln)
            for a, b in spans:
                for idx in range(max(0, a), min(len(chars), b)):
                    chars[idx] = ' '
            masked_lines.append(''.join(chars))
        s = '\n'.join(masked_lines)

    # 遮罩会话已知债券代码、简称、别名及已识别产品账户原名
    known_tokens: set[str] = set()
    for anc in (state.get('bond_anchors') or {}).values():
        if not isinstance(anc, dict):
            continue
        for k in ('bond_code', 'bond_name'):
            val = anc.get(k)
            if isinstance(val, str) and len(val.strip()) >= 2:
                known_tokens.add(val.strip())
        for al in (anc.get('aliases') or []):
            if isinstance(al, str) and len(al.strip()) >= 2 and (not al.strip().isdigit() or len(al.strip()) >= 6):
                known_tokens.add(al.strip())
    for arr_key in ('inquiries', 'quotes', 'deals'):
        for item in (state.get(arr_key) or []):
            f = item.get('fields') if isinstance(item, dict) else None
            if not isinstance(f, dict):
                continue
            for k in ('bond_code', 'bond_name', 'our_account_raw'):
                val = f.get(k)
                if isinstance(val, str) and len(val.strip()) >= 2:
                    known_tokens.add(val.strip())
    for tok in sorted(known_tokens, key=len, reverse=True):
        s = s.replace(tok, ' ')

    # 遮罩信托/资管产品户名及通用 "<名称><数字>号"（如 "汇鑫63号"、"XX63号" 中的 63）
    acc_re = e.get('ACCOUNT_KEYWORDS_RE')
    if acc_re is not None:
        s = acc_re.sub(' ', s)
    s = re.sub(r'[A-Za-z\u4e00-\u9fff][A-Za-z0-9\u4e00-\u9fff\-（）()]{0,18}?\d+\s*号', ' ', s)
    # 遮罩本轮已被规则消费的价格尾数简写 token（如 R175 "80 bid" 中已解析为 2.80% 的 "80"），防止模型复用于数量槽
    for sh in ((analysis or {}).get('shorthand_recognitions') or []):
        if not isinstance(sh, dict):
            continue
        rtok = str(sh.get('raw_token') or '').strip()
        if rtok:
            s = re.sub(rf'(?<![0-9.]){re.escape(rtok)}(?![0-9.])', ' ', s)
    # 千分位由金额解析器验证。直接删除数字间的逗号会把“2.18，500万”拼错。
    return e['_PROTECTED_NUMBER'].sub(' ', s)


def _volume_has_valid_evidence(f_num: float, masked_text: str) -> bool:
    """模型只能补入唯一可核对的数量。带明确单位的正数放行，无单位小整数仍禁作数量。"""
    if f_num <= 0.0 or f_num > 500000.0:
        return False
    engine = _spot_engine()
    text = re.sub(r'(?<![A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', ' ', masked_text, flags=re.I)
    if '净价' in text or '全价' in text:
        cash = engine['extract_price_form_token'](text)
        if cash:
            a, b = cash['span']
            text = text[:a] + ' ' + text[b:]
    spans, rejected = engine['amount_expression_spans'](text, domain='spot')
    if rejected:
        return False
    amounts = {n for _, _, n, _ in spans}
    for a, b, *_ in reversed(spans):
        text = text[:a] + ' ' + text[b:]
    for match in re.finditer(
        r'(?<![0-9A-Za-z.])((?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?)(?:\s*(千))?(?![0-9A-Za-z.%])',
        text, re.I,
    ):
        number, unit = match.groups()
        number = number.replace(',', '')
        if not unit and float(number) < 100:
            continue
        amount = float(number) * 100 if unit == '千' else engine['parse_single_volume'](match[0])
        if amount is not None and 0.0 < amount <= 500000:
            amounts.add(amount)
    return amounts == {f_num}


def _has_second_person_yield_recap(raw_text: str, f_num: float, our_direction: str | None) -> bool:
    """仅当对手/经纪商显式复述我方挂单如 '你Bid2.64' / '你ofr 2.15' 且方向与询价单我方方向一致时放行。"""
    d = str(our_direction or '').strip().lower()
    if d not in ('bid', 'ofr'):
        return False
    tok = f'{float(f_num):g}'
    if 'e' in tok or 'E' in tok:
        tok = format(float(f_num), 'f').rstrip('0').rstrip('.')
    return bool(re.search(rf'你\s*{re.escape(d)}\s*[:：]?\s*0*{re.escape(tok)}0*(?![0-9.])', raw_text, re.I))


def _numeric_token_in_masked_text(fv: int | float, masked_text: str) -> bool:
    val = float(fv)
    tok = f'{val:g}'
    if 'e' in tok or 'E' in tok:
        tok = format(val, 'f').rstrip('0').rstrip('.')
    if '.' in tok:
        pattern = rf'(?<![0-9.])0*{re.escape(tok)}0*(?![0-9.])'
    else:
        pattern = rf'(?<![0-9.])0*{re.escape(tok)}(?:\.0+)?(?![0-9.])'
    return bool(re.search(pattern, masked_text))


def _strip_image_placeholders(raw: str) -> str:
    return re.sub(r'\[/(?:pic|face)/[^\]]+\]', '', str(raw or '')).strip()


def _effective_vision(message: dict) -> str:
    """消息级视觉开关：on / off / auto（缺省 auto）。接收服务会把 SPOT_VISION 或请求里的 vision 写进 message_json。"""
    if str(message.get('vision_mode') or '').strip().lower() == 'off':
        return 'off'
    v = str(message.get('vision') or message.get('vision_mode') or 'auto').strip().lower()
    return v if v in ('on', 'off', 'auto') else 'auto'


def _is_image_message(message: dict) -> bool:
    return message.get('content_type') in ('image', 'mixed') or bool(
        re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I)
    )


def _add_notice(out: dict, code: str, message: dict) -> None:
    ma = out.setdefault('message_analysis', {})
    notices = ma.setdefault('notices', [])
    item = {'message_id': str(message.get('message_id', '')), 'code': code}
    if item not in notices:
        notices.append(item)


def _image_issue_output(e: dict, message: dict, pre_turn_state: dict, code: str, reason: str) -> dict:
    """图片类问题（原图缺失 / 关闭视觉跳过 / 转录失败）且没有可解析文字时：记录本轮消息与问题，needs_clarification，绝不静默当寒暄。"""
    mid_str = str(message.get('message_id', ''))
    raw = str(message.get('raw_text') or '')
    new_state = copy.deepcopy(pre_turn_state)
    if mid_str not in new_state.get('seen_message_ids', []):
        new_state['turn_seq'] = int(new_state.get('turn_seq', 0)) + 1
        if '_expire_stale_inquiries' in e:
            e['_expire_stale_inquiries'](new_state, message)
        new_state.setdefault('seen_message_ids', []).append(mid_str)
        new_state.setdefault('sources', {})[mid_str] = {
            'message_id': mid_str,
            'sender_id': message.get('sender_id'),
            'message_direction': message.get('message_direction'),
            'message_time': message.get('message_time'),
            'raw_text': raw[:500],
        }
        new_state['version'] = int(new_state.get('version', 0)) + 1
    issue = {'message_id': mid_str, 'code': code}
    new_state.setdefault('issues', []).append(issue)
    if '_compact_spot_state' in e:
        e['_compact_spot_state'](new_state, current_mid=mid_str, for_wire=False)
    out = e['_format_spot_output'](
        new_state,
        message,
        processing_status='needs_clarification',
        intents=[],
        quote_results=[],
        fuzzy_results=[],
        amendment_results=[],
        deal_results=[],
        message_items=[],
        shorthands=[],
        issues=[issue],
        attr_level='UNRESOLVED',
        attr_reason=reason,
        target_inquiry_ids=[],
        target_quote_ids=[],
        target_fuzzy_inquiry_ids=[],
    )
    out['message_analysis']['needs_llm_fallback'] = False
    out['message_analysis']['llm_patch_allowed'] = False
    out['entity_lookup_requests'] = []
    return out


def prepare_spot_context(
    message_json: str,
    state_json: str = '{}',
    history_json: str = '[]',
    images_present: bool = False,
    master_data_json: str = '[]',
) -> dict:
    e = _spot_engine()
    message = (
        loads_workflow_field(message_json, 'message')
        if isinstance(message_json, str)
        else copy.deepcopy(loads_workflow_field(message_json, 'message'))
    )
    e['validate_spot_message'](message)
    state = e['load_spot_state'](state_json, message)
    raw_state_bd = None
    if isinstance(state_json, str) and 2 < len(state_json) <= 72000:
        try:
            raw_state_obj = json.loads(state_json)
            if isinstance(raw_state_obj, dict):
                raw_state_bd = raw_state_obj.get('business_date')
        except ValueError:
            raw_state_bd = None
    msg_bd = e['_business_date'](message)
    state_bd = state.get('business_date')
    raw_state_reusable = (
        isinstance(state_json, str)
        and 2 < len(state_json) <= 72000
        and int(state.get('version') or 0) > 0
        and isinstance(raw_state_bd, str)
        and bool(raw_state_bd)
        and raw_state_bd == state_bd
        and (msg_bd == '1970-01-01' or state_bd == msg_bd)
    )
    if isinstance(history_json, str):
        history = loads_workflow_field(history_json or '[]', 'history')
    elif history_json is None:
        history = []
    elif isinstance(history_json, list):
        history = list(history_json)
    else:
        history = history_json
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    else:
        master_data_json = _unpack_master_data_field(master_data_json)

    security = _spot_security_scan({'message': message, 'history': history})
    if security['verdict'] == 'block':
        sec_base_str = state_json if raw_state_reusable else _ensure_state_under_limit(state, max_chars=72000)
        blocked = _security_spot_output(message, state, security)
        return dict(
            blocked,
            fast='yes',
            image_mode='no',
            security_base_state_json=sec_base_str,
            message_json='{}',
            history_json='[]',
            master_data_json='[]',
        )

    # V-03：在 history 重放前仅解析并索引一次 master_data_json（O(M + H) 替代 O(H * M)）
    master_index = _build_master_data_index(master_data_json)

    # 若调用方未持久化 state_json 而传入了同会话前序 history_json，按序重放建态
    history_replayed = False
    for old in history:
        e['validate_spot_message'](old)
        if (str(old['conversation_id']) != str(message['conversation_id'])
                or (old.get('source_account_id') and message.get('source_account_id')
                    and old['source_account_id'] != message['source_account_id'])):
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if str(old['message_id']) == str(message['message_id']):
            continue
        if (str(old['message_id']) not in state.get('seen_message_ids', [])
                and str(old['message_id']) not in (state.get('message_quote_links') or {})):
            replayed = e['process_spot_message'](old, state, product_resolver=_product_resolver(master_index, old, replay=True))
            state = _enrich_with_master_data(replayed, master_data_json, master_index=master_index)['state']
            history_replayed = True

    history = scope_history(history, 'spot', state)
    can_transcribe = images_present and _is_spot_llm_enabled(message) and _effective_vision(message) != 'off'
    scoped, reason = message_scope(message, 'spot', images_present=can_transcribe, state=state)
    if (reason == 'MEDIA_CAPTION' and message.get('content_type') == 'image'
            and not strip_media_placeholders(message.get('raw_text'))):
        # 声明为图片且只有占位符：与空正文纯图同路，保留 IMAGE_ORIGINAL_MISSING / IMAGE_SKIPPED 诊断。
        # text/mixed 的纯占位仍按「混合图文缺实际附件整条忽略」处理。
        scoped, reason = dict(message, raw_text='',
                              source_raw_text=message.get('source_raw_text', message.get('raw_text') or '')), ''
    if reason:
        # 仍经过原归约器的会话与重复消息校验，不进入补名、OCR 或模型。
        out = e['process_spot_message'](message, state)
        out['entity_lookup_requests'] = []
        packed = _spot_output_pack(out)
        return dict(packed, fast='yes', image_mode='no', message_json='{}', history_json='[]',
                    master_data_json='[]', security_base_state_json=packed['state_json'])
    message = scope_reply(scoped, 'spot')
    units = e['conversation_plan'](message, 'spot')
    # 先验证同会话历史，再在工作流内解析短称。宿主只提供候选，不得改变上一轮状态。
    message.pop('_spot_reference_risk', None)
    reference_risk = None
    ref_mutated = False
    if (not _is_image_message(message) and message['message_id'] not in state.get('seen_message_ids', ())
            and len(units) == 1 and not units[0].get('members')
            and message['message_id'] not in (state.get('message_quote_links') or {})):
        next_state, reference_risk = prepare_reference(message, state, _reference_candidates(master_index), history)
        ref_mutated = next_state is not state
        state = next_state
    message.pop('preceding_private_messages', None)
    if reference_risk:
        message['_spot_reference_risk'] = reference_risk

    # process_spot_message 与 _image_issue_output 均会在内部深拷贝 state，无需在此额外 deepcopy。
    # 未发生 history 重放或短称前态修改时直接复用已过上限检查的 state_json，避免重复序列化。
    _pre_state_cache: list[str] = []

    def _pre_turn_state_json() -> str:
        if not _pre_state_cache:
            if (raw_state_reusable and not history_replayed and not ref_mutated
                    and raw_state_bd == state.get('business_date')):
                _pre_state_cache.append(state_json)
            else:
                _pre_state_cache.append(_ensure_state_under_limit(state, max_chars=72000))
        return _pre_state_cache[0]

    def _safe_spot_passthrough(val, kind: str, fallback: str = '[]') -> str:
        try:
            return pack_workflow_field(val, kind)
        except ValueError:
            return fallback

    def _master_wire_json(*, for_slow: bool) -> str:
        if isinstance(master_data_json, str) and len(master_data_json) <= 74999:
            return master_data_json or '[]'
        if not for_slow:
            return ''
        return _safe_spot_passthrough('[]' if master_data_json in (None, '') else master_data_json, 'master', '[]')

    kind = message.get('content_type', 'text')
    raw = str(message.get('raw_text') or '')
    has_pic_tag = bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I))
    mid_str = str(message.get('message_id', ''))
    ocr_transcript = message.get('ocr_text_normalized') or message.get('transcription')
    has_valid_ocr = bool(
        message.get('ocr_status') == 'ok'
        and isinstance(ocr_transcript, str)
        and strip_media_placeholders(ocr_transcript)
    )
    if has_valid_ocr and not raw.strip():
        message = dict(message, raw_text=ocr_transcript.strip())
        raw = message['raw_text']
    msg_json_str = pack_workflow_field(message, 'message')
    is_image_msg = (kind in ('image', 'mixed') or has_pic_tag) and not (has_valid_ocr and not images_present)
    llm_enabled = _is_spot_llm_enabled(message)
    vision = 'off' if not llm_enabled else _effective_vision(message)

    def _pack_fast(out_obj: dict) -> dict:
        out_obj = _enrich_with_master_data(out_obj, master_data_json, master_index=master_index)
        add_reference_risk(out_obj, reference_risk)
        out_obj = _apply_spot_canonical_enrichment(out_obj, message)
        out_obj['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out_obj, message)
        packed_obj = _spot_output_pack(out_obj)
        return dict(
            packed_obj,
            fast='yes',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json='[]',
            master_data_json=_master_wire_json(for_slow=False),
        )

    def _pack_needs_llm(out_obj: dict) -> dict:
        # 既有回归测试（如 test_spot_reoffer_receipt_evidence / test_review_batch1_security_and_dsl /
        # test_spot_bond_workflow）在 fast='no' 时仍会读取 result_json / current_results_json /
        # message_analysis_json，因此保留 _spot_output_pack，仅避免重复构建无读者 entity_lookup_requests。
        out_obj.setdefault('entity_lookup_requests', [])
        packed_obj = _spot_output_pack(out_obj)
        return dict(
            packed_obj,
            fast='no',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json=_safe_spot_passthrough(history[-16:], 'history', '[]') if history else '[]',
            master_data_json=_master_wire_json(for_slow=True),
        )

    # 关闭视觉（vision=off 或行内无视觉模型）：有图也不进 OCR，工作流必须成功。
    # 纯图仍保留 IMAGE_SKIPPED 诊断。带图片占位的文案已由 message_scope 整条忽略。
    if is_image_msg and vision == 'off' and mid_str not in state.get('seen_message_ids', []):
        if not _strip_image_placeholders(raw):
            return _pack_fast(_image_issue_output(
                e, message, state, 'IMAGE_SKIPPED',
                '视觉识别已关闭（vision=off），图片未进入 OCR，需人工查看原图',
            ))
        out = e['process_spot_message'](message, state, _units=units, product_resolver=_product_resolver(master_index, message))
        _add_notice(out, 'IMAGE_SKIPPED', message)
        out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
        add_reference_risk(out, reference_risk)
        needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
        if needs_llm:
            return _pack_needs_llm(out)
        out = _apply_spot_canonical_enrichment(out, message)
        out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message)
        packed = _spot_output_pack(out)
        return dict(
            packed,
            fast='yes',
            image_mode='no',
            security_base_state_json=_pre_turn_state_json(),
            message_json=msg_json_str,
            history_json='[]',
            master_data_json=_master_wire_json(for_slow=False),
        )

    # 若是带原图的图像消息，进入 Qwen Vision OCR 支路
    if is_image_msg and images_present:
        pre_turn_state_str = _pre_turn_state_json()
        return {
            'fast': 'no',
            'image_mode': 'yes',
            'security_base_state_json': pre_turn_state_str,
            'result_json': '{}',
            'state_json': pre_turn_state_str,
            'processing_status': '',
            'message_json': msg_json_str,
            'history_json': _safe_spot_passthrough(history[-16:], 'history', '[]') if history else '[]',
            'master_data_json': _master_wire_json(for_slow=True),
            'quote_results_json': '[]',
            'current_results_json': '[]',
            'amendment_results_json': '[]',
            'deal_results_json': '[]',
            'business_records_json': '[]',
            'message_analysis_json': '{}',
            'entity_lookup_requests_json': '[]',
        }

    # 图文类型或含图片占位符但缺失原图字节时，对齐 context_workflow 显式标记 IMAGE_ORIGINAL_MISSING + needs_clarification，禁止静默当 CHAT 放行
    if is_image_msg and not images_present and mid_str not in state.get('seen_message_ids', []):
        return _pack_fast(_image_issue_output(
            e, message, state, 'IMAGE_ORIGINAL_MISSING',
            '图片原件缺失（IMAGE_ORIGINAL_MISSING），需补传原图或人工核对',
        ))

    out = e['process_spot_message'](message, state, _units=units, product_resolver=_product_resolver(master_index, message))
    out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
    add_reference_risk(out, reference_risk)
    needs_llm = bool(llm_enabled and out.get('message_analysis', {}).get('needs_llm_fallback'))
    if needs_llm:
        return _pack_needs_llm(out)
    out = _apply_spot_canonical_enrichment(out, message)
    out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message)
    packed = _spot_output_pack(out)
    return dict(
        packed,
        fast='yes',
        image_mode='no',
        security_base_state_json=_pre_turn_state_json(),
        message_json=msg_json_str,
        history_json='[]',
        master_data_json=_master_wire_json(for_slow=False),
    )


def _spot_prompt_ref(value: str) -> str:
    """去掉会话键产生的随机前缀差异，保留业务实体的种类和顺序。"""
    return re.sub(r'^([a-z]{1,12})-[0-9a-f]{6,8}-(\d{4,})$', r'\1-local-\2', value)


def _spot_model_view(payload: dict) -> dict:
    """仅对送模型的标识做等价映射，原消息、引用和状态仍按真实主键保存。"""
    messages = {}

    def project(obj, field=''):
        if isinstance(obj, dict):
            return {key: project(obj[key], key) for key in sorted(obj)}
        if isinstance(obj, list):
            return [project(item, field) for item in obj]
        if not isinstance(obj, str) or not obj:
            return obj
        if field == 'conversation_id':
            return 'current-session'
        if field.endswith(('message_id', 'message_ids')):
            return messages.setdefault(obj, f'msg-{len(messages) + 1}')
        if field.endswith(('inquiry_id', 'quote_id', 'deal_id', 'inquiry_ids', 'quote_ids', 'deal_ids')):
            return _spot_prompt_ref(obj)
        return obj

    return project(payload)


def _spot_model_inquiry(target: str, prior: dict) -> str | None:
    if not target or '-local-' not in target:
        return target
    # 仅允许命中本会话已有的唯一询价。非法目标不允许降级成未指定目标。
    matches = [str(i['inquiry_id']) for i in prior.get('inquiries') or []
               if i.get('inquiry_id') and _spot_prompt_ref(str(i['inquiry_id'])) == target]
    return matches[0] if len(matches) == 1 else None


def prepare_spot_prompt(
    message_json: str,
    state_json: str,
    history_json: str = '[]',
    ocr_output: str = '',
    security_base_state_json: str = '',
) -> dict:
    message = loads_workflow_field(message_json, 'message')
    state = loads_workflow_object(state_json, 'state')
    original_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    history = loads_workflow_field(history_json or '[]', 'history')
    # 若 state 已包含 pre 节点的预演态，回退至本轮前态 original_state 构造给大模型的因果上下文
    prompt_state = original_state if str(message.get('message_id', '')) in (state.get('seen_message_ids') or []) else state

    sec = _spot_security_scan({'message': message, 'history': history, 'ocr_output': ocr_output})
    if sec['verdict'] == 'block':
        blocked = _security_spot_output(message, original_state, sec)
        return dict(blocked, payload_json='', message_json='{}', security_blocked='yes')

    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = _is_image_message(message) and _effective_vision(message) != 'off'
    transcription = None
    ocr_failed = False
    if has_ocr_text:
        try:
            cleaned = _unwrap_spot_model_json_text(ocr_output)
            doc = json.loads(cleaned) if isinstance(cleaned, str) else cleaned
            if not isinstance(doc, dict):
                raise ValueError('OCR_JSON_OBJECT_REQUIRED')
            raw_transcription = doc.get('transcription')
            if not isinstance(raw_transcription, str) or not strip_media_placeholders(raw_transcription):
                raise ValueError('TRANSCRIPTION_REQUIRED')
            transcription = raw_transcription.strip()
        except (ValueError, TypeError):
            ocr_failed = True
    elif needs_ocr:
        ocr_failed = True

    if not ocr_failed and transcription:
        # OCR 转录同义词归一化（0fr→ofr、6id→bid …）：只作用于转录文本，聊天原文不动；前后文本与替换明细留痕
        ocr_trace = _spot_ocr_normalization_trace(transcription)
        norm_transcription = ocr_trace['ocr_text_normalized']
        if not strip_media_placeholders(norm_transcription):
            ocr_failed = True
        else:
            transcription = norm_transcription
            message.update(ocr_trace)
            message.setdefault('source_raw_text', message.get('raw_text', ''))
            message['raw_text'] = (str(message.get('raw_text') or '') + '\n' + transcription).strip()
            message['transcription'] = transcription
            message['ocr_status'] = 'ok'

    if ocr_failed:
        # 视觉开启但转录为空/损坏/剥占位符后为空：不是提示词注入，不按安全拦截；坏转录绝不送模型。
        # 纯图保留 OCR_FAILED 诊断。图文消息交 message_scope 整条忽略，不执行残缺指令。
        message['ocr_status'] = 'failed'
        if not _strip_image_placeholders(message.get('raw_text')):
            e = _spot_engine()
            failed_out = _image_issue_output(
                e, message, original_state, 'OCR_FAILED',
                '图片转录失败（OCR_FAILED），坏转录未送模型，需人工查看原图',
            )
            packed = _spot_output_pack(failed_out)
            # security_blocked=yes 仅作为「短路直出」的路由标记，业务状态为 needs_clarification
            return dict(packed, payload_json='', message_json=pack_workflow_field(message, 'message'), security_blocked='yes')

    scoped, reason = message_scope(message, 'spot', state=prompt_state)
    if reason:
        engine = _spot_engine()
        state = engine['load_spot_state'](original_state, message)
        result = engine['_ignore_spot_turn'](state, scoped, reason)
        return dict(_spot_output_pack(result), payload_json='', message_json='{}', security_blocked='yes')
    message = scope_reply(scoped, 'spot')
    if isinstance(history, list):
        history = [
            old for old in history
            if not isinstance(old, dict) or not (
                old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
                or old.get('processing_status') in ('needs_clarification', 'security_blocked')
            )
        ][-16:]
    history = scope_history(history, 'spot', prompt_state)
    reply_snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    reply_ctx = message.get('reply_context') if isinstance(message.get('reply_context'), dict) else None
    # 必须在切片及模型编号映射之前定位引用。关联报价既可能是行情号，也可能是询价业务号。
    reply = message.get('reply_reference') if isinstance(message.get('reply_reference'), dict) else {}
    ref_mid = (message.get('reply_to_message_id') or reply.get('message_id') or (reply_snap or {}).get('message_id')
               or (reply_ctx or {}).get('message_id'))
    pins = {prompt_state.get('focus_inquiry_id'), prompt_state.get('focus_quote_id'), message.get('target_quote_id')}
    if ref_mid:
        pins.update((prompt_state.get('message_quote_links') or {}).get(ref_mid, ()))
    for group in ('inquiries', 'quotes', 'deals'):
        for row in (reply_ctx or {}).get(group) or ():
            if isinstance(row, dict):
                pins.update(row.get(key) for key in ('inquiry_id', 'quote_id', 'deal_id'))
    pins.discard(None)
    pins.discard('')
    for row in prompt_state.get('quotes') or ():
        if ref_mid and (ref_mid in (row.get('source_message_ids') or ())
                        or ref_mid in (row.get('source_message_id'), row.get('updated_message_id'))):
            pins.add(row['quote_id'])
    for row in prompt_state.get('inquiries') or ():
        if (row.get('business_quote_id') in pins or pins.intersection(row.get('related_quote_ids') or ())
                or (ref_mid and ref_mid in (row.get('source_message_ids') or ()))):
            pins.add(row['inquiry_id'])
    pinned_ids = {_spot_prompt_ref(str(ref)) for ref in pins}

    def prompt_window(records, limit):
        selected, recent_rows = [], []
        for row in records:
            if any(_spot_prompt_ref(str(row[k])) in pinned_ids for k in (
                'inquiry_id', 'last_inquiry_id', 'last_quote_id',
            ) if row.get(k)):
                selected.append(row)
            else:
                recent_rows.append(row)
        spare = max(0, limit - len(selected))
        return (recent_rows[-spare:] if spare else []) + selected

    payload = {
        'message': {
            'message_id': message['message_id'],
            'conversation_id': message['conversation_id'],
            'message_direction': message.get('message_direction'),
            'sender_id': message.get('sender_id'),
            'message_time': message.get('message_time'),
            'reply_to_message_id': message.get('reply_to_message_id'),
            'target_quote_id': message.get('target_quote_id'),
            'raw_text': message['raw_text'],
        },
        'focus_inquiry_id': prompt_state.get('focus_inquiry_id'),
        'focus_quote_id': prompt_state.get('focus_quote_id'),
        'active_fuzzy_inquiries': [
            {
                'fuzzy_inquiry_id': f['fuzzy_inquiry_id'],
                'status': f.get('status'),
                'fields': f.get('fields'),
            }
            for f in prompt_state.get('fuzzy_inquiries', [])
            if f.get('status') == 'open'
        ][-5:],
        'active_inquiries': prompt_window([
            {
                'inquiry_id': i['inquiry_id'],
                'status': i['status'],
                'version': i['version'],
                'fields': i['fields'],
            }
            for i in prompt_state.get('inquiries', [])
            if i.get('status') not in ('cancelled',)
        ], 10),
        'bond_anchors': prompt_window(prompt_state.get('bond_anchors', {}).values(), 15),
    }
    # 被引消息：引文原文（快照优先）与被引消息已识别出的行情/询价/成交，供模型判断当前短句指向哪只券、以哪一价为锚点
    if reply_snap and str(reply_snap.get('raw_text') or '').strip():
        payload['message']['reply_snapshot'] = {
            'message_id': reply_snap.get('message_id'),
            'message_direction': reply_snap.get('message_direction'),
            'raw_text': str(reply_snap.get('raw_text') or '')[:2000],
        }
    if reply_ctx:
        payload['message']['reply_context'] = {
            k: reply_ctx.get(k)
            for k in ('message_id', 'source', 'quotes', 'inquiries', 'deals')
            if reply_ctx.get(k)
        }
    if message.get('ocr_status') == 'failed':
        payload['message']['ocr_status'] = 'failed'
    empty_keys = (
        'result_json',
        'state_json',
        'processing_status',
        'quote_results_json',
        'current_results_json',
        'amendment_results_json',
        'deal_results_json',
        'business_records_json',
        'message_analysis_json',
        'entity_lookup_requests_json',
    )
    payload = _spot_model_view(payload)
    payload_json_str = _compact_spot_json(payload)
    for recent in (6, 2, 0):
        if len(payload_json_str) < 75000:
            break
        payload['context_truncated'] = True
        payload['bond_anchors'] = prompt_window(payload['bond_anchors'], recent)
        payload['active_inquiries'] = prompt_window(payload['active_inquiries'], recent)
        payload_json_str = _compact_spot_json(payload)
    if len(payload_json_str) >= 75000:
        # P1-05: 渐进裁剪锚点别名、钉住条目、引文与超长正文，避免大消息触发 WORKFLOW_PROMPT_TOO_LARGE
        payload['context_truncated'] = True
        for anc_row in payload.get('bond_anchors') or ():
            if isinstance(anc_row, dict) and isinstance(anc_row.get('aliases'), list):
                anc_row['aliases'] = anc_row['aliases'][:6]
        payload['bond_anchors'] = list(payload.get('bond_anchors') or ())[-4:]
        payload['active_inquiries'] = list(payload.get('active_inquiries') or ())[-4:]
        msg_obj = payload.get('message') if isinstance(payload.get('message'), dict) else {}
        if isinstance(msg_obj.get('reply_snapshot'), dict) and isinstance(msg_obj['reply_snapshot'].get('raw_text'), str):
            msg_obj['reply_snapshot']['raw_text'] = msg_obj['reply_snapshot']['raw_text'][:600]
        if isinstance(msg_obj.get('reply_context'), dict):
            for rk in ('quotes', 'inquiries', 'deals'):
                if isinstance(msg_obj['reply_context'].get(rk), list):
                    msg_obj['reply_context'][rk] = msg_obj['reply_context'][rk][:3]
        payload_json_str = _compact_spot_json(payload)
        if len(payload_json_str) >= 75000 and isinstance(msg_obj.get('raw_text'), str) and len(msg_obj['raw_text']) > 16000:
            msg_obj['raw_text'] = msg_obj['raw_text'][:16000]
            payload_json_str = _compact_spot_json(payload)
        if len(payload_json_str) >= 75000:
            payload['bond_anchors'] = []
            payload['active_inquiries'] = []
            payload['active_fuzzy_inquiries'] = []
            msg_obj.pop('reply_context', None)
            msg_obj.pop('reply_snapshot', None)
            payload_json_str = _compact_spot_json(payload)
    if len(payload_json_str) >= 75000:
        raise ValueError('WORKFLOW_PROMPT_TOO_LARGE')
    msg_out_str = pack_workflow_field(message, 'message')
    return {
        'payload_json': payload_json_str,
        'message_json': msg_out_str,
        'security_blocked': 'no',
        **{k: '' for k in empty_keys},
    }


def finalize_spot_context(
    model_output: str,
    message_json: str,
    state_json: str,
    master_data_json: str = '[]',
    security_base_state_json: str = '',
) -> dict:
    e = _spot_engine()
    message = loads_workflow_field(message_json, 'message')
    master_data_json = _unpack_master_data_field(master_data_json)
    loaded_state = e['load_spot_state'](state_json, message)
    security_base_state = (
        e['load_spot_state'](security_base_state_json, message)
        if security_base_state_json
        else copy.deepcopy(loaded_state)
    )
    # 若 loaded_state 已包含 pre 阶段预演记录，从本轮前的干净前态 security_base_state 正式归约，避免重复累计版本
    base_state = (
        copy.deepcopy(security_base_state)
        if str(message.get('message_id', '')) in (loaded_state.get('seen_message_ids') or [])
        else loaded_state
    )

    parsed_model = {}
    llm_invoked = bool(isinstance(model_output, str) and model_output.strip())
    if model_output:
        try:
            raw_m = _unwrap_spot_model_json_text(model_output) if isinstance(model_output, str) else model_output
            parsed_model = json.loads(raw_m) if isinstance(raw_m, str) else (raw_m or {})
        except (ValueError, TypeError):
            parsed_model = {}

    sec = _spot_security_scan({
        'message': message,
        'raw_model_output': model_output,
        'model_output': parsed_model,
    })
    if sec['verdict'] == 'block':
        return _security_spot_output(message, security_base_state, sec)

    scoped, reason = message_scope(message, 'spot', state=base_state)
    if reason:
        return _spot_output_pack(e['process_spot_message'](message, base_state))
    message = scope_reply(scoped, 'spot')

    # 运行证据绑定上下文状态归约，并融合真实大模型提取且通过八道零恶化仲裁门控校验的要素
    master_index = _build_master_data_index(master_data_json)
    llm_enabled = _is_spot_llm_enabled(message)
    # 只按原文复现前置句界。业务模型不具备拆分、合并、重排原文的权限。
    units = e['conversation_plan'](message, 'spot')
    out = e['process_spot_message'](message, base_state, _units=units,
                                    product_resolver=_product_resolver(master_index, message))
    raw_text = str(message.get('raw_text') or '')
    msg_dir = _effective_workflow_direction(message, out.get('state'))
    if not llm_enabled:
        llm_invoked = False
    analysis_obj = out.get('message_analysis') or {}
    quote_list = out.get('quote_results') or []
    masked_numeric_source = _mask_spot_text_for_numeric_evidence(
        raw_text,
        out['state'],
        e,
        analysis=analysis_obj,
        quote_results=quote_list,
    )
    model_events = parsed_model.get('events') if isinstance(parsed_model, dict) else None
    events = [ev for ev in model_events if isinstance(ev, dict)] if isinstance(model_events, list) else []
    applied_events = set()
    is_withdraw_or_cancel = bool(
        re.search(r'\[\s*withdraw\s+msg\s*\]', raw_text, re.I)
        or 'CANCEL' in (out.get('message_intents') or [])
        or 'DEAL' in (out.get('message_intents') or [])
        or out.get('deal_results')
    )
    # 确定性门闩已判定为疑问/在位/未知数字/多券孤立尾数/成交锁定/撤回撤单的消息，或关闭大模型开关时，模型事件不得补槽
    patch_allowed = bool(
        llm_enabled
        and not is_withdraw_or_cancel
        and analysis_obj.get('llm_patch_allowed', True)
    )
    if patch_allowed and events:
        rule_tids = [str(x) for x in (analysis_obj.get('target_inquiry_ids') or []) if x]
        closed_statuses = frozenset({'filled', 'cancelled', 'withdrawn', 'expired'})
        forbidden_ev_intents = frozenset({'CANCEL', 'CHAT', 'DEAL', 'DEAL_REPORT'})
        field_aliases = {
            'our_yield_pct': 'yield_pct',
            'our_volume_wan': 'volume_wan',
        }
        for event_index, ev in enumerate(events):
            ev_intent = str(ev.get('intent') or '').strip().upper()
            if ev_intent in forbidden_ev_intents:
                continue
            tid = _spot_model_inquiry(str(ev.get('target_inquiry_id') or '').strip(), base_state)
            if tid is None:
                continue
            raw_fields = ev.get('fields') or {}
            if not isinstance(raw_fields, dict):
                continue
            fields: dict = {}
            for raw_fk, raw_fv in raw_fields.items():
                canon_fk = field_aliases.get(raw_fk, raw_fk)
                if raw_fv is not None or canon_fk not in fields:
                    fields[canon_fk] = raw_fv

            target_inqs = []
            if rule_tids:
                if tid:
                    if tid in rule_tids:
                        target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == tid]
                elif len(rule_tids) == 1:
                    only_id = rule_tids[0]
                    target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == only_id]
            else:
                if tid:
                    target_inqs = [inq for inq in out['state'].get('inquiries', []) if inq['inquiry_id'] == tid]
                else:
                    ev_code = str(fields.get('bond_code') or '').strip().split('.')[0]
                    ev_name = str(fields.get('bond_name') or '').strip()
                    if ev_code or ev_name:
                        matched_active = [
                            inq for inq in out['state'].get('inquiries', [])
                            if str(inq.get('status') or '') not in closed_statuses
                            and (
                                (ev_code and str(inq.get('fields', {}).get('bond_code') or '').split('.')[0] == ev_code)
                                or (ev_name and str(inq.get('fields', {}).get('bond_name') or '') == ev_name)
                            )
                        ]
                        if len(matched_active) == 1:
                            target_inqs = matched_active

            for inq in target_inqs:
                if (str(inq.get('status') or '') in closed_statuses or inq.get('deal_locked')
                        or (inq.get('fields') or {}).get('our_direction_source') == 'default_bid'
                        or message.get('source_text_complete') is False):
                    continue
                scoped = _spot_target_line(raw_text, inq['fields'])
                if (not scoped or len(set(rule_tids)) > 1 or e['CONDITIONAL_RE'].search(scoped)
                        or e['ACK_CTX_NEGATION_RE'].search(scoped) or out.get('issues')):
                    continue
                # 目标即使由询价号命中，也须满足本轮明示的券码和市场。
                cur_code, cur_mkt = bond_code_parts(inq['fields'].get('bond_code'), inq['fields'].get('market'))
                ev_code, ev_mkt = bond_code_parts(fields.get('bond_code'), fields.get('market'))
                if ((cur_code and ev_code and cur_code != ev_code) or (cur_mkt and ev_mkt and cur_mkt != ev_mkt)
                        or (ev_mkt and fields.get('market') and str(fields['market']).upper() != ev_mkt)):
                    continue
                mutated = False
                for fk, fv in fields.items():
                    if fv is None or inq['fields'].get(fk) is not None:
                        continue
                    # 发言方单侧写槽硬门控（G2）：对手发言严禁写入我方量/我方户名/交割；我方发言严禁改写对手价量
                    if msg_dir == 'received':
                        if fk in ('volume_wan', 'our_account_raw', 'settlement_raw', 'delivery_date', 'delivery_date_cn'):
                            continue
                        if fk == 'yield_pct' and not _has_second_person_yield_recap(
                            raw_text,
                            fv if isinstance(fv, (int, float)) and not isinstance(fv, bool) else -1.0,
                            inq['fields'].get('our_direction'),
                        ):
                            continue
                    else:
                        if fk in ('counter_yield_pct', 'counter_volume_wan'):
                            continue

                    # 户名、清算、行权和标的已按原文边界、报价归属及主数据处理。
                    # 任意子串、模型推算日期或另一行数字不能再次改写这些字段。
                    if fk == 'our_direction' and fv in ('bid', 'ofr'):
                        if (quote_list or not rule_tids or '要素' in scoped
                                or not re.search(r'买|卖|收|出|(?:^|[^A-Za-z])(?:bid|ofr|offer)(?![A-Za-z])', scoped, re.I)):
                            continue
                        # 仅当原文明确含对应方向线索时补齐缺失的 our_direction；对方发来消息时买卖词需按我方视角翻转
                        msg_dir_u = msg_dir
                        self_bid_cue, self_ofr_cue = _spot_self_direction_cues(
                            scoped, e,
                            bond_names=(fields.get('bond_name'), inq['fields'].get('bond_name')),
                            bond_codes=(fields.get('bond_code'), inq['fields'].get('bond_code')),
                        )
                        if msg_dir_u == 'received':
                            # 对手说 "出/ofr/卖/给你" -> 我方是 bid；对手说 "收/bid/买/点/tkn" -> 我方是 ofr
                            bid_cue, ofr_cue = self_ofr_cue, self_bid_cue
                        else:
                            bid_cue, ofr_cue = self_bid_cue, self_ofr_cue
                        if (fv == 'bid' and bid_cue and not ofr_cue) or (fv == 'ofr' and ofr_cue and not bid_cue):
                            inq['fields'][fk] = fv
                            mutated = True
                    elif fk in ('yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan'):
                        if '\n' in raw_text.strip():
                            continue
                        if isinstance(fv, bool) or not isinstance(fv, (int, float)):
                            continue
                        try:
                            f_num = float(fv)
                        except (ValueError, TypeError, OverflowError):
                            continue
                        if not math.isfinite(f_num):
                            continue
                        if fk in ('yield_pct', 'counter_yield_pct'):
                            if _unique_yield_evidence(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                        else:
                            if _volume_has_valid_evidence(f_num, masked_numeric_source):
                                inq['fields'][fk] = f_num
                                mutated = True
                if mutated:
                    applied_events.add(event_index)
                    if inq['fields'].get('volume_wan') is not None:
                        filled_v = float(inq['fields'].get('filled_volume_wan') or 0.0)
                        inq['fields']['remaining_volume_wan'] = max(0.0, float(inq['fields']['volume_wan']) - filled_v)
                    if 'enrich_delivery_date_fields' in e:
                        e['enrich_delivery_date_fields'](inq['fields'], message.get('message_time'))
                    if '_enrich_inquiry_bid_ofr_highlight' in e:
                        e['_enrich_inquiry_bid_ofr_highlight'](inq)
                    for list_key in ('current_results', 'final_results', 'message_items'):
                        for item in out.get(list_key, []):
                            if isinstance(item, dict) and item.get('inquiry_id') == inq['inquiry_id'] and 'fields' in item:
                                item['fields'] = copy.deepcopy(inq['fields'])

    if applied_events:
        if 'build_business_records' in e:
            out['business_records'] = e['build_business_records'](out['state'])
        else:
            inq_by_id = {inq['inquiry_id']: inq for inq in out['state'].get('inquiries', [])}
            for rec in out.get('business_records', []):
                if rec.get('inquiry_id') in inq_by_id:
                    rec['fields'] = copy.deepcopy(inq_by_id[rec['inquiry_id']]['fields'])

    if llm_invoked:
        out.setdefault('message_analysis', {})['llm_invoked'] = True
        out['message_analysis']['llm_event_count'] = len(applied_events)
        out['message_analysis']['llm_patch_applied'] = bool(applied_events)
    if message.get('ocr_status') == 'ok' and message.get('ocr_text_normalized'):
        ma = out.setdefault('message_analysis', {})
        ma['ocr_text_raw'] = message.get('ocr_text_raw') or ''
        ma['ocr_text_normalized'] = message.get('ocr_text_normalized') or ''
        ma['transcription'] = message.get('transcription') or ma['ocr_text_normalized']
        mid_k = str(message.get('message_id') or '')
        src_map = (out.get('state') or {}).get('sources')
        if mid_k and isinstance(src_map, dict) and isinstance(src_map.get(mid_k), dict):
            src_map[mid_k]['ocr_text_raw'] = ma['ocr_text_raw']
            src_map[mid_k]['ocr_text_normalized'] = ma['ocr_text_normalized']
            src_map[mid_k]['transcription'] = ma['transcription']
            # 追溯时保留含占位符的收发原文，业务依据仍使用移除文件名后拼接的文本。
            if 'source_raw_text' in message:
                src_map[mid_k]['source_raw_text'] = message['source_raw_text']
    if message.get('ocr_status') == 'failed':
        # 视觉开启但转录失败：文字照常解析，图片内容未知，需人工查看
        ocr_issue = {'message_id': str(message.get('message_id', '')), 'code': 'OCR_FAILED'}
        if ocr_issue not in out.setdefault('issues', []):
            out['issues'].append(ocr_issue)
            out['state'].setdefault('issues', []).append(ocr_issue)
        out['processing_status'] = 'needs_clarification'
    elif _is_image_message(message) and _effective_vision(message) == 'off':
        _add_notice(out, 'IMAGE_SKIPPED', message)
    llm_entity_hints = (
        parsed_model.get('entity_type_hints')
        if isinstance(parsed_model, dict) and isinstance(parsed_model.get('entity_type_hints'), list)
        else []
    )
    out = _enrich_with_master_data(out, master_data_json, master_index=master_index)
    add_reference_risk(out, message.get('_spot_reference_risk'))
    out = _apply_spot_canonical_enrichment(out, message)
    out['entity_lookup_requests'] = _build_spot_entity_lookup_requests(out, message, llm_hints=llm_entity_hints)
    return _spot_output_pack(out, candidate_event_count=len(events) if llm_invoked else None)
