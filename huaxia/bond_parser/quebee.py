"""现券解析（bond_parser）内置森浦 Quebee 三套 MQ 报文构造器（零后置篡改）。

所有下游格式要求（询价 / 批量行情 / 成交）均在 `bond_parser` 解析动作内一次性生成并序列化为不可变 JSON 载荷，
进入 MQ 队列到最终发送全程不修改任何业务字段或时间戳。
"""
from __future__ import annotations

import copy
import hashlib
import json
import os
import re
from typing import Any

from huaxia.bond_identity import bond_code_display, bond_code_parts, bound_bond_entity
from huaxia.bond_parser.business_view import complete_bond_identity
from huaxia.bond_parser.extractors import (
    extract_bargain_flag,
    extract_bilateral_side_flags,
    extract_broker_comp_id,
    extract_oco_flag,
    extract_price_type_and_value,
    extract_private_quote_flag,
    extract_quebee_side,
    extract_quote_divided_flag,
    extract_security_type,
    extract_settlement_quebee,
    extract_trade_conditions,
    extract_yield_type,
    format_epoch_ms,
    format_quebee_number,
    format_quebee_size,
    format_transact_time_ms,
)
from huaxia.money_brokers import broker_id as broker_for_row, broker_label_id
from huaxia.spot_bond_parser import parse_volume_expr, split_code_market

QUEBEE_TOPIC_INQUIRY_DEFAULT = 'quebee.inquiry'
QUEBEE_TOPIC_QUOTE_DEFAULT = 'quebee.quote_new'
QUEBEE_TOPIC_DEAL_DEFAULT = 'quebee.deal_details'


def _norm_bname_key(name: str | None) -> str:
    return re.sub(r'\s+|\([^()]*\)|【[^【】]*】|BC$', '', str(name or '')).strip().upper()


_P_VOL_CLEAN_RE = re.compile(r'(?<=[0-9万亿千万kwKWeeEdD])[Pp]+(?=$|[\s*+/])')
_SINGLE_P_VOL_RE = re.compile(
    r'(?<![0-9A-Za-z.])(\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)\s*(kw|k|ed|e|w|千万|亿元|万元|亿|万)?[Pp]+\*?(?![A-Za-z0-9.])',
    re.I,
)


def _strip_p_for_vol(tok: str) -> str:
    return _P_VOL_CLEAN_RE.sub('', str(tok or '').strip())


def _extract_p_divided_volumes(
    ev_text: str,
    *,
    bond_code: str | None = None,
    bond_name: str | None = None,
) -> tuple[float | None, float | None, float | None]:
    """在不改动冻结内核 `spot_bond_parser.py` 的前提下，为带 `P` 拆分后缀的数量（如 `3000P/5000`、`3000P`、`2kP`）回填万元数值。
    返回 `(bid_vol_wan, ofr_vol_wan, single_vol_wan)`。
    """
    work = str(ev_text or '')
    if not work or ('p' not in work.lower()):
        return None, None, None
    work = re.sub(r'(?:中债|中证|估值|行权/到期)[^\s]*', ' ', work)
    work = re.sub(r'\b\d{6,9}\.(?:IB|SH|SZ|BJ)\b', ' ', work, flags=re.I)
    if bond_code:
        work = work.replace(str(bond_code), ' ')
    if bond_name:
        work = work.replace(str(bond_name), ' ')

    # 1. 分离双边斜杠对：`3000P/5000`、`--/3000P`、`2kP/5kP`
    for pm in re.finditer(r'([^\s/]+)\s*/\s*([^\s/]+)', work):
        raw_l, raw_r = pm.group(1), pm.group(2)
        if 'p' not in raw_l.lower() and 'p' not in raw_r.lower():
            continue
        lv, _ = parse_volume_expr(_strip_p_for_vol(raw_l))
        rv, _ = parse_volume_expr(_strip_p_for_vol(raw_r))
        if lv is not None or rv is not None:
            single = rv if rv is not None else lv
            return lv, rv, single

    # 2. 交错双边：`2.05* 3000P / 1.98** 5000`
    if work.count('/') == 1:
        left_seg, right_seg = work.split('/', 1)
        lm = _SINGLE_P_VOL_RE.search(left_seg)
        rm = _SINGLE_P_VOL_RE.search(right_seg)
        lv = parse_volume_expr(_strip_p_for_vol(lm.group(0)))[0] if lm else None
        rv = parse_volume_expr(_strip_p_for_vol(rm.group(0)))[0] if rm else None
        if lv is not None or rv is not None:
            return lv, rv, (rv if rv is not None else lv)

    # 3. 单边带 P 数量：`bid 2.03* 3000P`、`2kP ofr`
    sm = _SINGLE_P_VOL_RE.search(work)
    if sm:
        sv, _ = parse_volume_expr(_strip_p_for_vol(sm.group(0)))
        if sv is not None:
            return None, None, sv
    return None, None, None


def _resolve_sender_receiver_names(message: dict[str, Any]) -> dict[str, str]:
    direction = str(message.get('message_direction') or 'sent').strip().lower()
    is_sent = (direction == 'sent')
    our_name = str(message.get('our_trader_name') or message.get('source_account_id') or '我方交易员').strip()
    peer_name = str(message.get('counterparty_name') or '对手方').strip()
    sender_name = str(message.get('sender_name') or (our_name if is_sent else peer_name)).strip()
    sender_id = str(message.get('sender_id') or (our_name if is_sent else peer_name)).strip()
    our_open_id = str(message.get('source_account_id') or our_name).strip()
    peer_open_id = str(message.get('peer_id') or message.get('target_id') or message.get('conversation_id') or peer_name).strip()

    from_name = our_name if is_sent else (sender_name or peer_name)
    to_name = peer_name if is_sent else our_name
    from_open_id = sender_id
    to_open_id = peer_open_id if is_sent else our_open_id

    conv_type = str(message.get('conversation_type') or 'single').strip().lower()
    is_group = (conv_type == 'group')
    im_meta = message.get('im') if isinstance(message.get('im'), dict) else {}
    group_name = str(message.get('group_name') or im_meta.get('group_name') or (peer_name if is_group else '')).strip() if is_group else ''
    group_open_id = str(message.get('group_id') or im_meta.get('group_id') or (message.get('conversation_id') if is_group else '')).strip() if is_group else ''

    return {
        'from_qq': str(message.get('from_qq') or ''),
        'from_name': from_name,
        'from_open_id': from_open_id,
        'to_qq': str(message.get('to_qq') or ''),
        'to_name': to_name,
        'to_open_id': to_open_id,
        'to_group_name': group_name,
        'to_group_open_id': group_open_id,
    }


def _lookup_exact_institution_code(name: str | None, fuzzy_service: Any | None) -> str:
    s = str(name or '').strip()
    if not s or broker_label_id(s) or fuzzy_service is None or not hasattr(fuzzy_service, 'lookup_best_entity'):
        return ''
    try:
        hit = fuzzy_service.lookup_best_entity(s, ('institution',))
        if isinstance(hit, dict) and hit.get('match_status') == 'matched' and float(hit.get('score') or 0.0) >= 0.95:
            return str(hit.get('code') or '').strip()
    except Exception:  # noqa: BLE001
        return ''
    return ''


def _resolve_our_and_counter_party_on_deal(df: dict[str, Any], message: dict[str, Any]) -> tuple[str, str]:
    """根据成交行买方/卖方及我方方向，还原 (partyName 我方机构原文, counterPartyName 对手方原文)。"""
    seller = str(df.get('seller_raw') or '').strip()
    buyer = str(df.get('buyer_raw') or '').strip()
    our_dir = str(df.get('our_direction') or '').strip().lower()
    cp_fallback = str(df.get('counterparty_name') or '').strip()

    if our_dir == 'ofr':
        party_name = seller
        counter_name = buyer or cp_fallback
    elif our_dir == 'bid':
        party_name = buyer
        counter_name = seller or cp_fallback
    else:
        party_name = ''
        counter_name = cp_fallback or buyer or seller
    return party_name, counter_name


def enrich_spot_result_with_quebee_fields(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any],
    fuzzy_service: Any | None = None,
    es_resolved: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """在 `bond_parser` 解析动作内，为所有行情、询价、成交补齐森浦 Quebee 所需识别字段与债券代码/简称。"""
    res = copy.deepcopy(engine_result)
    raw_text = str(message.get('raw_text') or '')
    msg_time = message.get('message_time')
    msg_dir = str(message.get('message_direction') or 'sent').strip().lower()
    cp_name = str(message.get('counterparty_name') or '')
    sender_name = str(message.get('sender_name') or '')
    intents = list(res.get('message_intents') or [])
    state = res.get('state') if isinstance(res.get('state'), dict) else {}

    bond_lookup = (es_resolved or {}).get('bond_lookup') if isinstance(es_resolved, dict) else None
    es_items = (es_resolved or {}).get('items') if isinstance(es_resolved, dict) else None
    bond_id_cache: dict[tuple[str, str, str], tuple[str | None, str | None]] = {}
    inst_code_cache: dict[str, str] = {}

    def _complete_bond_cached(b_code: Any, b_name: Any, b_market: Any) -> tuple[str | None, str | None]:
        c_str = str(b_code or '').strip()
        n_str = str(b_name or '').strip()
        m_str = str(b_market or '').strip()
        ckey = (c_str, m_str, n_str)
        if ckey in bond_id_cache:
            return bond_id_cache[ckey]
        if isinstance(bond_lookup, dict) and bond_lookup:
            hit = bound_bond_entity({'bond_code': c_str, 'market': m_str, 'bond_name': n_str}, bond_lookup)
            if isinstance(hit, dict):
                h_code = hit.get('code') or hit.get('bond_code') or hit.get('entity_code')
                h_short = hit.get('short_name') or hit.get('name') or hit.get('bond_name') or hit.get('full_name')
                parts = bond_code_parts(h_code)
                ans = (bond_code_display(h_code, parts[1] or m_str) or None, n_str or h_short or None)
                bond_id_cache[ckey] = ans
                return ans
        shared_ckey = f'{c_str}\x1f{m_str}\x1f{n_str}'
        if isinstance(es_resolved, dict):
            shared_cache = es_resolved.setdefault('_bond_id_cache', {})
            cached_val = shared_cache.get(shared_ckey)
            # 共享缓存只复用做过主数据冲突核验的条目：[full, short, risks_checked, risk_reasons]
            if isinstance(cached_val, (list, tuple)) and len(cached_val) >= 4 and cached_val[2] is True:
                ans = (cached_val[0], cached_val[1])
                bond_id_cache[ckey] = ans
                return ans
        es_degraded = bool(isinstance(es_resolved, dict) and (es_resolved.get('es_warnings') or []))
        eff_fuzzy = None if es_degraded else fuzzy_service
        risk_list: list[str] = []
        ans = complete_bond_identity(
            b_code,
            b_name,
            market=b_market,
            state=state,
            fuzzy_service=eff_fuzzy,
            risks=risk_list,
        )
        bond_id_cache[ckey] = ans
        if isinstance(es_resolved, dict):
            es_resolved.setdefault('_bond_id_cache', {})[shared_ckey] = [ans[0], ans[1], True, list(risk_list)]
        return ans

    def _lookup_inst_cached(name: str | None) -> str:
        s = str(name or '').strip()
        if not s or broker_label_id(s):
            return ''
        if s in inst_code_cache:
            return inst_code_cache[s]
        if isinstance(es_items, list):
            for it in es_items:
                if (
                    isinstance(it, dict)
                    and it.get('entity_type') == 'institution'
                    and it.get('match_status') == 'matched'
                    and float(it.get('score') or 0.0) >= 0.95
                    and s in (it.get('raw_mention'), it.get('short_name'), it.get('full_name'), it.get('matched_value'))
                ):
                    code = str(it.get('code') or '').strip()
                    inst_code_cache[s] = code
                    return code
        code = _lookup_exact_institution_code(s, fuzzy_service)
        inst_code_cache[s] = code
        return code

    # 当 Dify 工作流已产出规范 Quebee 语义字段（quebee_fields_canonical=True）时，宿主仅做 ES 主数据代码/简称回填与只读透传，绝不再跑冲突正则。
    is_canonical = bool(res.get('quebee_fields_canonical'))
    _globals_cache: dict[str, Any] = {}

    def _get_global_extracts() -> tuple[str, str, dict[str, str], str]:
        if 'computed' not in _globals_cache:
            g_oco = extract_oco_flag(raw_text)
            if g_oco != '0' and len(res.get('quote_results') or []) > 1:
                # 券行内的互斥条件只约束该券。仅独立的组合标题可由各行继承。
                first_line = raw_text.strip().split('\n', 1)[0]
                if any(extract_oco_flag(q.get('evidence_text')) != '0'
                       for q in res['quote_results'] if isinstance(q, dict)):
                    g_oco = extract_oco_flag(first_line) if not re.search(r'\d', first_line) else '0'
            g_priv = extract_private_quote_flag(raw_text)
            g_conds = extract_trade_conditions(raw_text)
            g_broker = extract_broker_comp_id(
                raw_text,
                counterparty_name=cp_name,
                sender_name=sender_name,
            )
            _globals_cache['computed'] = (g_oco, g_priv, g_conds, g_broker)
        return _globals_cache['computed']

    for q in res.get('quote_results') or []:
        if not isinstance(q, dict):
            continue
        qf = q.setdefault('fields', {})
        ev_text = str(q.get('evidence_text') or qf.get('evidence_text') or raw_text)
        sec_id, sym = _complete_bond_cached(
            qf.get('bond_code'),
            qf.get('bond_name'),
            qf.get('market'),
        )
        if is_canonical and 'price_type' in qf and 'bargain_flag' in qf:
            qf['security_id'] = sec_id or ''
            qf['symbol'] = sym or str(qf.get('bond_name') or '')
            qf['security_type'] = qf.get('security_type') or extract_security_type(
                sec_id or qf.get('bond_code'), sym or qf.get('bond_name'), raw_text=ev_text, counterparty_name=cp_name,
            )
            continue
        side_flags = extract_bilateral_side_flags(ev_text, quote_side=qf.get('quote_side'))
        p_bid_vol, p_ofr_vol, p_single_vol = _extract_p_divided_volumes(
            ev_text,
            bond_code=qf.get('bond_code'),
            bond_name=qf.get('bond_name'),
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
                qf.get('ofr_volume_wan')
                if qf.get('ofr_volume_wan') is not None
                else (qf.get('bid_volume_wan') if qf.get('bid_volume_wan') is not None else p_single_vol)
            )
        global_oco, global_private, global_conds, global_broker_id = _get_global_extracts()
        seg_oco = extract_oco_flag(ev_text)
        oco_val = seg_oco if seg_oco != '0' else global_oco
        seg_priv = extract_private_quote_flag(ev_text)
        priv_val = 'Y' if (seg_priv == 'Y' or global_private == 'Y' or '暗盘' in (qf.get('tags') or ())) else 'N'

        typed = qf.get('market_prices') or {}
        if typed:
            one = next(iter(typed.values())) if len(typed) == 1 else {}
            p_type = {'N': '1', 'F': '2', 'Y': '3'}.get(one.get('kind'), '')
            p_str = format_quebee_number(one.get('value')) if p_type else ''
        else:
            p_type, p_str, _ = extract_price_type_and_value(
                ev_text,
                yield_pct=qf.get('yield_pct')
                if qf.get('yield_pct') is not None
                else (qf.get('ofr_yield_pct') if qf.get('ofr_yield_pct') is not None else qf.get('bid_yield_pct')),
                net_price=qf.get('net_price'),
                full_price=qf.get('full_price'),
            )
        y_type = extract_yield_type(ev_text, price_type=p_type)
        settl = extract_settlement_quebee(qf.get('settlement_raw'), ev_text, msg_time)
        conds = extract_trade_conditions(ev_text)
        for ck, cv in global_conds.items():
            if not conds.get(ck) and cv:
                conds[ck] = cv
        broker_id = broker_for_row(qf, ev_text, raw_text) or global_broker_id
        sec_type = extract_security_type(
            sec_id or qf.get('bond_code'),
            sym or qf.get('bond_name'),
            raw_text=ev_text,
            counterparty_name=cp_name,
        )

        qf['security_id'] = sec_id or ''
        qf['symbol'] = sym or str(qf.get('bond_name') or '')
        qf['security_type'] = sec_type
        qf['on_behalf_of_comp_id'] = broker_id
        qf['price_type'] = p_type
        qf['price_str'] = p_str
        qf['yield_type'] = y_type
        qf['bargain_flag'] = side_flags['bargain_flag']
        qf['bid_bargain_flag'] = side_flags['bid_bargain_flag']
        qf['ofr_bargain_flag'] = side_flags['ofr_bargain_flag']
        qf['quote_divided_flag'] = side_flags['quote_divided_flag']
        qf['bid_quote_divided_flag'] = side_flags['bid_quote_divided_flag']
        qf['ofr_quote_divided_flag'] = side_flags['ofr_quote_divided_flag']
        qf['oco_flag'] = oco_val
        qf['private_quote'] = priv_val
        qf['trade_date'] = settl['trade_date']
        qf['settl_type'] = settl['settl_type']
        qf['settl_date'] = settl['settl_date']
        qf['clear_speed'] = settl['clear_speed']
        qf['exchange'] = conds['exchange']
        qf['whole'] = conds['whole']
        qf['continuation'] = conds['continuation']
        qf['refund'] = conds['refund']
        qf['refund_num'] = conds['refund_num']
        qf['market_maker'] = conds['market']

    # 2. 丰富会话询价单（state.inquiries / current_results / final_results）
    mid = str(message.get('message_id') or '')
    t_inqs = set((res.get('message_analysis') or {}).get('target_inquiry_ids') or [])

    def _enrich_inquiry_dict(inq_obj: dict[str, Any], *, recompute_derived: bool = False) -> None:
        iid = str(inq_obj.get('inquiry_id') or '')
        inf = inq_obj.setdefault('fields', {})
        is_touched = (
            iid in t_inqs
            or str(inq_obj.get('updated_message_id') or '') == mid
            or str(inq_obj.get('created_message_id') or '') == mid
        )
        sec_id, sym = _complete_bond_cached(
            inf.get('bond_code'),
            inf.get('bond_name'),
            inf.get('market'),
        )
        # 只对本轮触及的询价强制重算派生字段。未触及的历史询价不能拿当前轮时间/方向改写旧方向、日期、清算。
        if is_canonical and not (recompute_derived and is_touched) and 'price_type' in inf and 'side_code' in inf:
            inf['security_id'] = sec_id or ''
            inf['symbol'] = sym or str(inf.get('bond_name') or '')
            inf['security_type'] = inf.get('security_type') or extract_security_type(
                sec_id or inf.get('bond_code'), sym or inf.get('bond_name'),
                raw_text=(raw_text if is_touched else ''), counterparty_name=cp_name,
            )
            return
        src_text = raw_text if is_touched else ''
        if is_touched and inf.get('volume_wan') is None:
            _, _, p_inq_vol = _extract_p_divided_volumes(
                src_text,
                bond_code=inf.get('bond_code'),
                bond_name=inf.get('bond_name'),
            )
            if p_inq_vol is not None:
                inf['volume_wan'] = p_inq_vol
                if inf.get('orig_volume_wan') is None:
                    inf['orig_volume_wan'] = p_inq_vol
        p_type, p_str, _ = extract_price_type_and_value(
            src_text,
            yield_pct=inf.get('yield_pct'),
            net_price=inf.get('net_price'),
            full_price=inf.get('full_price'),
            price_form=inf.get('our_price_form'),
        )
        if is_touched or 'yield_type' not in inf:
            # 严格规则：只有该条消息正文出现“行权”二字才填 EXERCISE，否则默认 MATURITY
            if is_touched:
                inf['yield_type'] = extract_yield_type(raw_text, price_type=p_type)
            else:
                inf['yield_type'] = 'EXERCISE' if inf.get('exercise_flag') == '行权' else ('MATURITY' if p_type == '3' else '')

        if is_touched or 'bargain_flag' not in inf:
            inf['bargain_flag'] = extract_bargain_flag(raw_text) if is_touched else inf.get('bargain_flag', '0')
        if is_touched or 'quote_divided_flag' not in inf:
            inf['quote_divided_flag'] = extract_quote_divided_flag(raw_text) if is_touched else inf.get('quote_divided_flag', 'N')
        global_oco, global_private, _, _ = _get_global_extracts()
        if is_touched or 'oco_flag' not in inf:
            new_oco = global_oco if is_touched else '0'
            inf['oco_flag'] = new_oco if (is_touched and (new_oco != '0' or 'oco_flag' not in inf)) else inf.get('oco_flag', '0')
        if is_touched or 'private_quote' not in inf:
            if is_touched and global_private == 'Y':
                inf['private_quote'] = 'Y'
            else:
                inf.setdefault('private_quote', 'N')

        settl = extract_settlement_quebee(inf.get('settlement_raw'), src_text, msg_time)
        conds = extract_trade_conditions(src_text)
        for ck in ('exchange', 'whole', 'continuation', 'refund', 'refund_num', 'market'):
            if conds.get(ck):
                inf[f'quebee_{ck}'] = conds[ck]
            else:
                inf.setdefault(f'quebee_{ck}', '')

        side_code = extract_quebee_side(
            inf.get('our_direction'),
            src_text,
            intents=intents if is_touched else (),
            message_direction=msg_dir,
            is_market_quote=False,
            is_deal=False,
        )
        broker_id = inf.get('on_behalf_of_comp_id', '')
        if is_touched:
            broker_id = extract_broker_comp_id(
                src_text,
                counterparty_name=cp_name,
                sender_name=sender_name,
                broker_raw=inf.get('broker_raw'),
            ) or broker_id
        sec_type = extract_security_type(
            sec_id or inf.get('bond_code'),
            sym or inf.get('bond_name'),
            raw_text=src_text,
            counterparty_name=cp_name,
        ) or inf.get('security_type', '')

        inf['security_id'] = sec_id or ''
        inf['symbol'] = sym or str(inf.get('bond_name') or '')
        inf['security_type'] = sec_type
        inf['on_behalf_of_comp_id'] = broker_id
        if not is_touched and inf.get('side_code'):
            # 未触及的历史询价保留当时的方向、价格类型与交易/清算日期，不按当前轮时间、方向改写。
            for keep_key, new_val in (('price_type', p_type), ('our_price_str', p_str),
                                      ('trade_date', settl['trade_date']), ('settl_type', settl['settl_type']),
                                      ('settl_date', settl['settl_date']), ('clear_speed', settl['clear_speed'])):
                inf.setdefault(keep_key, new_val)
            return
        inf['price_type'] = p_type
        inf['our_price_str'] = p_str
        inf['side_code'] = side_code
        inf['trade_date'] = settl['trade_date']
        inf['settl_type'] = settl['settl_type']
        inf['settl_date'] = settl['settl_date']
        inf['clear_speed'] = settl['clear_speed']

    for lst_key in ('current_results', 'final_results'):
        for inq in res.get(lst_key) or []:
            if isinstance(inq, dict) and inq.get('inquiry_id'):
                _enrich_inquiry_dict(inq)
    if isinstance(state.get('inquiries'), list):
        for inq in state['inquiries']:
            if isinstance(inq, dict) and inq.get('inquiry_id'):
                _enrich_inquiry_dict(inq, recompute_derived=not is_canonical)

    # 3. 丰富成交单 deal_results
    for d in res.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        df = d.setdefault('fields', {})
        ev_text = str(d.get('evidence_text') or df.get('evidence_text') or raw_text)
        sec_id, sym = _complete_bond_cached(
            df.get('bond_code'),
            df.get('bond_name'),
            df.get('market'),
        )
        if is_canonical and 'price_type' in df and 'side_code' in df:
            party_name, counter_name = _resolve_our_and_counter_party_on_deal(df, message)
            df['security_id'] = sec_id or ''
            df['symbol'] = sym or str(df.get('bond_name') or '')
            df['party_name'] = party_name
            df['counter_party_name'] = counter_name
            df['party_id'] = _lookup_inst_cached(party_name)
            df['counter_party_id'] = _lookup_inst_cached(counter_name)
            continue
        p_type, p_str, y_str = extract_price_type_and_value(
            ev_text,
            yield_pct=df.get('yield_pct'),
            net_price=df.get('net_price'),
            full_price=df.get('full_price'),
            price_form=df.get('price_form'),
        )
        y_type = extract_yield_type(ev_text, price_type=p_type)
        settl = extract_settlement_quebee(df.get('settlement_raw') or df.get('clearing_time'), ev_text, msg_time)
        side_code = extract_quebee_side(
            df.get('our_direction'),
            ev_text,
            intents=intents,
            message_direction=msg_dir,
            is_deal=True,
        )
        party_name, counter_name = _resolve_our_and_counter_party_on_deal(df, message)
        df['security_id'] = sec_id or ''
        df['symbol'] = sym or str(df.get('bond_name') or '')
        df['price_type'] = p_type
        df['price_str'] = p_str
        df['yield_str'] = y_str
        df['yield_type'] = y_type
        df['side_code'] = side_code
        df['trade_date'] = settl['trade_date']
        df['settl_type'] = settl['settl_type']
        df['settl_date'] = settl['settl_date']
        df['transact_time'] = format_transact_time_ms(msg_time)
        df['party_name'] = party_name
        df['counter_party_name'] = counter_name
        df['party_id'] = _lookup_inst_cached(party_name)
        df['counter_party_id'] = _lookup_inst_cached(counter_name)
        df['bargain_flag'] = extract_bargain_flag(ev_text)
        df['quote_divided_flag'] = extract_quote_divided_flag(ev_text)
        df['oco_flag'] = extract_oco_flag(ev_text)
        df['private_quote'] = extract_private_quote_flag(ev_text)

    return res


def _resolve_our_direction_for_quote(
    qf: dict[str, Any],
    quote_obj: dict[str, Any],
    *,
    state: dict[str, Any],
    message: dict[str, Any],
) -> str:
    """为批量行情匹配我方已确立的交易方向（不从对手盘口买/卖边反向伪造我方方向）：
    1. 同券在谈询价单（按代码或规范化简称匹配）的 `our_direction`；
    2. 关联父模糊询盘 `parent_fuzzy_inquiry_id` 的 `our_direction`；
    3. 会话内所有活跃询价/模糊询盘方向一致时的唯一我方方向；
    若我方尚无方向，返回 ""，遵循《14-森浦Quebee三接口适配.md》“我方还没有方向时，行情不发，只在内部保留盘口”。
    """
    q_security = str(qf.get('security_id') or qf.get('bond_code') or '')
    q_code, q_suffix = split_code_market(q_security)
    q_market = qf.get('market') or (q_suffix if '.' in q_security else None)
    q_nk = _norm_bname_key(qf.get('symbol') or qf.get('bond_name'))

    active_dirs: set[str] = set()
    previous_dirs: set[str] = set()
    previous_bond = ''
    for inq in state.get('inquiries') or []:
        if not isinstance(inq, dict) or inq.get('status') in ('cancelled', 'expired'):
            continue
        inf = inq.get('fields') or {}
        od = str(inf.get('our_direction') or '').strip().lower()
        if od not in ('bid', 'ofr'):
            continue
        security = str(inf.get('security_id') or inf.get('bond_code') or '')
        ic, suffix = split_code_market(security)
        market = inf.get('market') or (suffix if '.' in security else None)
        ink = _norm_bname_key(inf.get('symbol') or inf.get('bond_name'))
        same = (q_code == ic) if q_code and ic else bool(q_nk and ink and q_nk == ink)
        if same and q_market and market and q_market != market:
            continue
        if inq.get('status') == 'filled':
            previous_dirs.add(od)
            if same and not previous_bond:
                previous_bond = od
            continue
        active_dirs.add(od)
        if same:
            return od

    pfid = str(quote_obj.get('parent_fuzzy_inquiry_id') or '').strip()
    for fz in state.get('fuzzy_inquiries') or []:
        if not isinstance(fz, dict) or fz.get('status') in ('cancelled', 'expired'):
            continue
        f_od = str((fz.get('fields') or {}).get('our_direction') or '').strip().lower()
        if f_od in ('bid', 'ofr'):
            active_dirs.add(f_od)
            if pfid and str(fz.get('fuzzy_inquiry_id') or '') == pfid:
                return f_od

    # 存在在谈业务时，已成交记录不能改变当前方向；已结案的其他券方向也不外溢给无关新券（仅保留同券历史）。
    if not active_dirs:
        if previous_bond:
            return previous_bond
    if len(active_dirs) == 1:
        return next(iter(active_dirs))

    explicit_our = str(message.get('our_direction') or '').strip().lower()
    if explicit_our in ('bid', 'ofr'):
        return explicit_our
    return ''


def _make_mq_item(
    *,
    topic: str,
    route: str,
    session_id: str,
    session_epoch: str,
    message_id: str,
    sub_key: str,
    send_time_ms: int,
    payload: dict[str, Any],
) -> dict[str, Any]:
    """在 `bond_parser` 内部完成最终 JSON 序列化与 SHA-256 锁定，后续 MQ 入队与发送零篡改。"""
    payload_copy = copy.deepcopy(payload)
    payload_json = json.dumps(payload_copy, ensure_ascii=False, allow_nan=False)
    payload_sha256 = hashlib.sha256(payload_json.encode('utf-8')).hexdigest()
    id_seed = f'mq-quebee|{topic}|{session_id}|{session_epoch}|{message_id}|{sub_key}'
    mq_id = 'mq-' + hashlib.sha256(id_seed.encode('utf-8')).hexdigest()[:28]
    return {
        'mq_message_id': mq_id,
        'topic': topic,
        'route': route,
        'domain': 'spot_bond',
        'parser_service': 'bond_parser',
        'partition_key': f'spot_bond::{session_id}',
        'message_id': message_id,
        'sub_key': sub_key,
        'send_time_ms': int(send_time_ms),
        'payload': payload_copy,
        'payload_json': payload_json,
        'payload_sha256': payload_sha256,
    }


def build_quebee_mq_messages(
    enriched_result: dict[str, Any],
    *,
    message: dict[str, Any],
    session_id: str,
    session_epoch: str = '',
    topic_inquiry: str | None = None,
    topic_quote: str | None = None,
    topic_deal: str | None = None,
    quote_source: str = 'nlp',
) -> list[dict[str, Any]]:
    """根据已富含 Quebee 字段的现券解析结果，在 `bond_parser` 内一次性生成森浦 Quebee 三套标准 MQ 报文。"""
    if enriched_result.get('processing_status') in ('security_blocked', 'ignored_non_spot'):
        return []
    intents = list(enriched_result.get('message_intents') or [])
    if intents == ['DUPLICATE_IGNORED']:
        return []

    t_inq = (topic_inquiry or os.environ.get('MQ_TOPIC_BOND_INQUIRY') or QUEBEE_TOPIC_INQUIRY_DEFAULT).strip()
    t_quo = (topic_quote or os.environ.get('MQ_TOPIC_BOND_QUOTE') or QUEBEE_TOPIC_QUOTE_DEFAULT).strip()
    t_dl = (topic_deal or os.environ.get('MQ_TOPIC_BOND_DEAL') or QUEBEE_TOPIC_DEAL_DEFAULT).strip()

    status_active = os.environ.get('QUEBEE_STATUS_ACTIVE', '')
    status_cancelled = os.environ.get('QUEBEE_STATUS_CANCELLED', '')
    status_deal = os.environ.get('QUEBEE_STATUS_DEAL', '')

    msg_id = str(message.get('message_id') or '')
    raw_text = str(message.get('raw_text') or '')
    # origMsg 只发聊天原文。OCR 归一化文本仅供解析，不改动原文（AGENTS.md）；空字符串 source_raw_text 不可回落 raw_text。
    orig_text = str(
        message['source_raw_text']
        if ('source_raw_text' in message and message['source_raw_text'] is not None)
        else raw_text
    )
    raw_st = message.get('send_time_ms') if message.get('send_time_ms') is not None else message.get('sendTime')
    eff_time_src = raw_st if (raw_st is not None and str(raw_st).strip() != '') else message.get('message_time')
    send_time_ms = format_epoch_ms(eff_time_src)
    hdr = _resolve_sender_receiver_names(message)
    state = enriched_result.get('state') if isinstance(enriched_result.get('state'), dict) else {}

    mq_items: list[dict[str, Any]] = []

    # =========================================================================
    # 一、询价（图 1：无 eventType，fromQQ..msgID 外层 + data 包裹 quoteID..eventSource）
    # =========================================================================
    analysis = enriched_result.get('message_analysis') if isinstance(enriched_result.get('message_analysis'), dict) else {}
    t_inqs = list(dict.fromkeys(analysis.get('target_inquiry_ids') or []))
    inquiry_intents = {'NEW_INQUIRY', 'COUNTER_QUOTE', 'MODIFY', 'SUPPLEMENT', 'MATCH_CONFIRM', 'CANCEL'}
    if t_inqs and (set(intents) & inquiry_intents) and 'DEAL_REPORT' not in intents:
        all_inqs: dict[str, dict[str, Any]] = {}
        for src_list in (state.get('inquiries') or [], enriched_result.get('current_results') or [], enriched_result.get('final_results') or []):
            for x in src_list:
                if isinstance(x, dict) and x.get('inquiry_id'):
                    all_inqs[str(x['inquiry_id'])] = x

        for idx, iid in enumerate(t_inqs):
            inq_obj = all_inqs.get(str(iid))
            if not isinstance(inq_obj, dict):
                continue
            inf = inq_obj.get('fields') or {}
            side_code = str(inf.get('side_code') or '')
            our_price_str = str(inf.get('our_price_str') or '')
            # 规范铁律：“我方还没有自己的价格时不发这条，不用行情价充我方价。”
            if not side_code or not our_price_str:
                continue
            sec_id = str(inf.get('security_id') or '').strip()
            if not sec_id:
                continue

            is_cancel = (inq_obj.get('status') == 'cancelled' or 'CANCEL' in intents)
            st_code = str(inq_obj.get('quebee_status') or (status_cancelled if is_cancel else status_active))
            size_str = format_quebee_size(inf.get('volume_wan'))
            orig_size_str = format_quebee_size(inf.get('orig_volume_wan') if inf.get('orig_volume_wan') is not None else inf.get('volume_wan'))
            p_type = str(inf.get('price_type') or '3')
            y_type = str(inf.get('yield_type') or ('MATURITY' if p_type == '3' else ''))

            data_obj: dict[str, Any] = {
                'quoteID': str(iid),
                'status': st_code,
            }
            traded_vol = inf.get('traded_volume_wan')
            if isinstance(traded_vol, (int, float)) and not isinstance(traded_vol, bool) and float(traded_vol) > 0:
                data_obj['tradedSize'] = float(traded_vol)
                if inf.get('last_traded_price') is not None:
                    data_obj['lastTradedPrice'] = format_quebee_number(inf.get('last_traded_price'))
                if inf.get('last_traded_volume_wan') is not None:
                    data_obj['lastTradedSize'] = format_quebee_size(inf.get('last_traded_volume_wan'))

            data_obj.update({
                'origSize': orig_size_str,
                'fqUpdateTime': send_time_ms,
                'onBehalfOfCompID': str(inf.get('on_behalf_of_comp_id') or ''),
                'securityID': sec_id,
                'symbol': str(inf.get('symbol') or ''),
                'securityType': str(inf.get('security_type') or ''),
                'side': side_code,
                'price': our_price_str,
                'priceType': p_type,
                'yieldType': y_type,
                'size': size_str,
                'tradeDate': str(inf.get('trade_date') or ''),
                'settlDate': str(inf.get('settl_date') or ''),
                'settlType': str(inf.get('settl_type') or ''),
                'privateQuote': str(inf.get('private_quote') or 'N'),
                'quoteDividedFlag': str(inf.get('quote_divided_flag') or 'N'),
                'bargainFlag': str(inf.get('bargain_flag') or '0'),
                'ocoFlag': str(inf.get('oco_flag') or '0'),
                'exchange': str(inf.get('quebee_exchange') or ''),
                'whole': str(inf.get('quebee_whole') or ''),
                'continuation': str(inf.get('quebee_continuation') or ''),
                'refund': str(inf.get('quebee_refund') or ''),
                'refundNum': str(inf.get('quebee_refund_num') or ''),
                'market': str(inf.get('quebee_market') or ''),
                'referenceInfo1': str(inf.get('reference_info1') or ''),
                'eventSource': 'std_dealer_market',
            })

            inq_payload = {
                'fromQQ': hdr['from_qq'],
                'fromName': hdr['from_name'],
                'fromOpenID': hdr['from_open_id'],
                'toQQ': hdr['to_qq'],
                'toName': hdr['to_name'],
                'toOpenID': hdr['to_open_id'],
                'msgID': msg_id,
                'sendTime': send_time_ms,
                'data': data_obj,
            }
            mq_items.append(_make_mq_item(
                topic=t_inq,
                route='inquiry',
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=msg_id,
                sub_key=f'inq-{idx}-{iid}',
                send_time_ms=send_time_ms,
                payload=inq_payload,
            ))

    # =========================================================================
    # 二、批量行情（图 2：eventType=quote_new，多券/双边拆分为多条 msgId = msgID + (10+n)）
    # =========================================================================
    quote_split_idx = 0
    for q in enriched_result.get('quote_results') or []:
        if (not isinstance(q, dict) or message.get('message_direction') == 'sent'
                or q.get('message_direction') == 'sent'):
            continue
        qf = q.get('fields') or {}
        if qf.get('quote_side') == 'pledge_quote':
            continue
        sec_id = str(qf.get('security_id') or '').strip()
        if not sec_id:
            continue

        our_dir = _resolve_our_direction_for_quote(qf, q, state=state, message=message)
        if not our_dir:
            # 规范第 24 行：“我方还没有方向时，行情不发，只在内部保留盘口。”
            continue
        side_code = extract_quebee_side(
            our_dir,
            raw_text,
            intents=intents,
            message_direction=str(message.get('message_direction') or 'received'),
            is_market_quote=True,
        )
        if not side_code:
            continue

        base_qid = str(q.get('quote_id') or f'sq-{msg_id}-{quote_split_idx}')
        bid_y = qf.get('bid_yield_pct')
        ofr_y = qf.get('ofr_yield_pct')
        net_p = qf.get('net_price')
        full_p = qf.get('full_price')
        p_type = str(qf.get('price_type') or '3')
        y_type = str(qf.get('yield_type') or ('MATURITY' if p_type == '3' else ''))

        def size_for_side(side: str) -> str:
            amount = qf.get(side + '_volume_wan')
            other = 'ofr' if side == 'bid' else 'bid'
            if amount is None and qf.get(other + '_volume_wan') is None and qf.get('quote_side') == side:
                amount = qf.get('volume_wan')
            return format_quebee_size(amount)

        # 组装该券需要拆出的单边盘口项：(quoteID, price_str, size_str, bargainFlag, quoteDividedFlag)
        legs: list[tuple[str, str, str, str, str]] = []
        typed = qf.get('market_prices') or {}
        leg_types = {}
        if typed:
            for sd in ('bid', 'ofr'):
                leg = typed.get(sd, {})
                if leg.get('risk') or leg.get('value') is None:
                    continue
                pt = {'N': '1', 'F': '2', 'Y': '3'}.get(leg.get('kind'))
                if not pt:
                    continue
                qid = base_qid if len(typed) == 1 else base_qid + ('-b' if sd == 'bid' else '-o')
                legs.append(
                    (
                        qid,
                        format_quebee_number(leg['value']),
                        format_quebee_size(qf.get(sd + '_volume_wan')),
                        str(qf.get(sd + '_bargain_flag') or '0'),
                        str(qf.get(sd + '_quote_divided_flag') or 'N'),
                    )
                )
                leg_types[qid] = pt
        elif bid_y is not None and ofr_y is not None:
            legs.append((
                f'{base_qid}-b',
                format_quebee_number(bid_y),
                format_quebee_size(qf.get('bid_volume_wan')),
                str(qf.get('bid_bargain_flag') or '0'),
                str(qf.get('bid_quote_divided_flag') or 'N'),
            ))
            legs.append((
                f'{base_qid}-o',
                format_quebee_number(ofr_y),
                format_quebee_size(qf.get('ofr_volume_wan')),
                str(qf.get('ofr_bargain_flag') or '0'),
                str(qf.get('ofr_quote_divided_flag') or 'N'),
            ))
        elif bid_y is not None:
            legs.append((
                base_qid,
                format_quebee_number(bid_y),
                size_for_side('bid'),
                str(qf.get('bid_bargain_flag') or qf.get('bargain_flag') or '0'),
                str(qf.get('bid_quote_divided_flag') or qf.get('quote_divided_flag') or 'N'),
            ))
        elif ofr_y is not None:
            legs.append((
                base_qid,
                format_quebee_number(ofr_y),
                size_for_side('ofr'),
                str(qf.get('ofr_bargain_flag') or qf.get('bargain_flag') or '0'),
                str(qf.get('ofr_quote_divided_flag') or qf.get('quote_divided_flag') or 'N'),
            ))
        elif net_p is not None or full_p is not None or qf.get('price_str'):
            p_val = str(qf.get('price_str') or format_quebee_number(full_p if full_p is not None else net_p))
            if p_val:
                legs.append((
                    base_qid,
                    p_val,
                    format_quebee_size(qf.get('volume_wan')),
                    str(qf.get('bargain_flag') or '0'),
                    str(qf.get('quote_divided_flag') or 'N'),
                ))

        ev_type = str(q.get('quebee_event_type') or 'quote_new')
        hide_names = ev_type in ('quote_ref', 'quote_ref_confirmed')
        q_status = str(q.get('quebee_status') or (status_cancelled if q.get('status') == 'cancelled' else status_active))

        for leg_qid, leg_price, leg_size, leg_bf, leg_pf in legs:
            if not leg_price:
                continue
            if leg_qid in leg_types:
                p_type = leg_types[leg_qid]
                y_type = extract_yield_type(q.get('evidence_text') or '', price_type=p_type)
            sub_msg_id = f'{msg_id}{10 + quote_split_idx}'
            q_data = {
                'quoteID': leg_qid,
                'quoteSource': quote_source,
                'securityID': sec_id,
                'symbol': str(qf.get('symbol') or ''),
                'side': side_code,
                'price': leg_price,
                'priceType': p_type,
                'yieldType': y_type,
                'size': leg_size,
                'bargainFlag': leg_bf,
                'quoteDividedFlag': leg_pf,
                'ocoFlag': str(qf.get('oco_flag') or '0'),
                'privateQuote': str(qf.get('private_quote') or 'N'),
                'refund': str(qf.get('refund') or ''),
                'refundNum': str(qf.get('refund_num') or ''),
                'clearSpeed': str(qf.get('clear_speed') or ''),
                'settlType': str(qf.get('settl_type') or ''),
                'settlDate': str(qf.get('settl_date') or ''),
            }
            q_payload = {
                'eventType': ev_type,
                'fromName': '' if hide_names else hdr['from_name'],
                'fromQQ': hdr['from_qq'],
                'toName': '' if hide_names else hdr['to_name'],
                'toQQ': hdr['to_qq'],
                'toGroupName': hdr['to_group_name'],
                'toGroupOpenID': hdr['to_group_open_id'],
                'msgID': msg_id,
                'msgId': sub_msg_id,
                'quoteID': leg_qid,
                'sendTime': send_time_ms,
                'status': q_status,
                'origMsg': orig_text,
                'data': q_data,
            }
            mq_items.append(_make_mq_item(
                topic=t_quo,
                route='batch_quote',
                session_id=session_id,
                session_epoch=session_epoch,
                message_id=msg_id,
                sub_key=f'quo-{quote_split_idx}-{leg_qid}',
                send_time_ms=send_time_ms,
                payload=q_payload,
            ))
            quote_split_idx += 1

    # =========================================================================
    # 三、成交（图 3：eventType=deal_details，fromName/toName 恒为空，每笔独立 msgId = msgID + (10+n)）
    # =========================================================================
    deal_split_idx = 0
    for d in enriched_result.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        # 裸确认可能展示上一张单据，只有本轮新建、修订、补充或撤回的成交才产生业务事件。
        if ('MATCH_CONFIRM' in intents and d.get('source_message_id')
                and msg_id not in {str(d.get(k) or '') for k in
                                   ('source_message_id', 'updated_message_id', 'withdrawn_message_id')}):
            continue
        df = d.get('fields') or {}
        sec_id = str(df.get('security_id') or '').strip()
        side_code = str(df.get('side_code') or '').strip()
        price_str = str(df.get('price_str') or '').strip()
        size_str = format_quebee_size(df.get('volume_wan'))
        if not sec_id or not side_code or not price_str or not size_str:
            continue

        deal_id = str(d.get('deal_id') or f'sd-{msg_id}-{deal_split_idx}')
        # 《森浦Quebee三接口适配》：secondaryTradeID / execID 用 sd- 编号。引擎内部成交编号是 bd-，
        # 这里确定性映射（同一成交编号改量/改对手后仍映射到同一个 sd-），不改引擎内部编号。
        if deal_id.startswith('bd-'):
            deal_id = 'sd-' + deal_id[3:]
        linked_qid = str(d.get('inquiry_id') or d.get('quote_id') or '')
        sub_msg_id = f'{msg_id}{10 + deal_split_idx}'
        p_type = str(df.get('price_type') or '3')
        y_type = str(df.get('yield_type') or ('MATURITY' if p_type == '3' else ''))
        y_str = price_str if p_type == '3' else str(df.get('yield_str') or '')
        d_status = (status_cancelled if d.get('status') in ('withdrawn', 'cancelled')
                    else str(d.get('quebee_status') or status_deal))

        d_data = {
            'secondaryTradeID': deal_id,
            'quoteID': linked_qid,
            'execID': deal_id,
            'transactTime': str(df.get('transact_time') or format_transact_time_ms(message.get('message_time'))),
            'securityID': sec_id,
            'symbol': str(df.get('symbol') or ''),
            'side': side_code,
            'price': price_str,
            'priceType': p_type,
            'yieldType': y_type,
            'yield': y_str,
            'size': size_str,
            'settlType': str(df.get('settl_type') or ''),
            'settlDate': str(df.get('settl_date') or ''),
            'tradeDate': str(df.get('trade_date') or ''),
            'partyID': str(df.get('party_id') or ''),
            'partyName': str(df.get('party_name') or ''),
            'traderID': str(df.get('trader_id') or ''),
            'traderName': str(df.get('trader_name') or ''),
            'counterPartyID': str(df.get('counter_party_id') or ''),
            'counterPartyName': str(df.get('counter_party_name') or ''),
            'counterTraderID': str(df.get('counter_trader_id') or ''),
            'counterTraderName': str(df.get('counter_trader_name') or ''),
            'trdSubType': '',
            'trdType': '',
            'trdMatchID': '',
            'allocText': '',
            'bridgePaymentFixedRate': '',
            'text': '',
        }
        d_payload = {
            'eventType': 'deal_details',
            'fromName': '',
            'fromQQ': '',
            'toName': '',
            'toQQ': '',
            'toGroupName': hdr['to_group_name'],
            'toGroupOpenID': hdr['to_group_open_id'],
            'msgID': msg_id,
            'msgId': sub_msg_id,
            'quoteID': linked_qid,
            'sendTime': send_time_ms,
            'status': d_status,
            'origMsg': orig_text,
            'data': d_data,
        }
        mq_items.append(_make_mq_item(
            topic=t_dl,
            route='deal',
            session_id=session_id,
            session_epoch=session_epoch,
            message_id=msg_id,
            sub_key=f'deal-{deal_split_idx}-{deal_id}',
            send_time_ms=send_time_ms,
            payload=d_payload,
        ))
        deal_split_idx += 1

    return mq_items
