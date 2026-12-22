"""资金（回购）业务可感知输出提取与跑批表样标准化（纯标准库）。"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
import re
from typing import Any

from huaxia.repo_parser.fuzzy_enrichment import account_binding
from huaxia.repo_parser.targets import money_effect_blocked, pending_amendment, source_quote_id
from huaxia.repo_parser.collateral_binding import collateral_inquiry_id

REPO_BUSINESS_COLUMNS: tuple[tuple[str, str], ...] = (
    ('intent_category', '意图分类'),
    ('sub_intent', '子意图'),
    ('our_direction', '我方交易方向'),
    ('repo_direction', '回购方向'),
    ('tenor', '期限'),
    ('our_rate_pct', '我方报价(%)'),
    ('our_amount_wan', '我方报量(万)'),
    ('counter_rate_pct', '对手方报价(%)'),
    ('counter_amount_wan', '对手方报量(万)'),
    ('deal_id', '成交ID'),
    ('inquiry_id', '询价ID'),
    ('deal_amount_wan', '成交量(万)'),
    ('deal_rate_pct', '成交利率(%)'),
    ('our_account', '本方产品户'),
    ('counterparty_name', '对手方/对手户'),
    ('settlement_speed', '清算速度'),
    ('collateral_summary', '押券/对券要求'),
    ('fast_path_label', '执行路径'),
    ('risk_flags_text', '风险标记'),
)


def format_repo_rate(val: float | int | None) -> float | None:
    """资金利率保留原始有效小数精度，不做2位小数四舍五入（仅消除二进制浮点噪点）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        return float(Decimal(str(round(float(val), 8))).normalize())
    except (InvalidOperation, ValueError, TypeError):
        return None


def _summarize_collateral(fields: dict[str, Any], collateral_results: list[dict[str, Any]] | None = None) -> str:
    parts: list[str] = []
    ctypes = fields.get('collateral_types') or []
    if isinstance(ctypes, list) and ctypes:
        parts.append('/'.join(str(x) for x in ctypes if x))
    rating = str(fields.get('rating_requirement_raw') or '').strip()
    if rating and rating not in parts:
        parts.append(rating)
    other = str(fields.get('other_requirements_raw') or '').strip()
    if other and other not in parts:
        parts.append(other)
    if not parts and collateral_results:
        last_c = collateral_results[-1]
        bonds = last_c.get('bond_items') or []
        kind = str(last_c.get('kind') or '')
        if bonds:
            first_name = bonds[0].get('bond_name_raw') or bonds[0].get('bond_code') or ''
            parts.append(f'{kind}({len(bonds)}只:{first_name})')
        elif kind:
            parts.append(kind)
    return ' '.join(parts).strip()


def _quote_side(proof, state, message):
    if proof.get('kind') == 'matched_quote' and proof.get('quote_id'):
        for quote in state.get('quotes') or []:
            if proof['quote_id'] in (quote.get('quote_id'), quote.get('business_quote_id')):
                if quote.get('message_direction'):
                    return quote['message_direction']
    ids = proof.get('message_ids') or []
    # 待应答提议保留提议和同意两份证据。报量或报价来自提议人。
    for key in (ids[:1] if proof.get('kind') == 'ack_confirmed_proposal' else reversed(ids)):
        if key == message.get('message_id'):
            return message.get('message_direction')
        source = (state.get('sources') or {}).get(key)
        if source:
            return source.get('message_direction')
    return None


def fill_price_sides(row, item, state, message, *, deal=False):
    """逐字段找原发言方。改价时只看同一询价的相反侧历史，不从成交金额回填两方。"""
    fields = {**item, **(item.get('fields') or {})}
    for key, suffix in (('rate_pct', 'rate'), ('amount_wan', 'amount')):
        if fields.get(key) is None:
            continue
        proof = (item.get('field_sources') or {}).get(key)
        if proof:
            side = _quote_side(proof, state, message)
        elif not deal and item.get('created_message_id') in (None, '', message.get('message_id')):
            side = item.get('message_direction') or message.get('message_direction')
        else:
            continue
        if side not in ('sent', 'received'):
            continue
        own, other = ('our_', 'counter_') if side == 'sent' else ('counter_', 'our_')
        row[own + suffix] = fields[key]
        for revision in reversed(item.get('history') or []):
            old = revision.get('fields') or {}
            if old.get(key) is None or any(
                old.get(k) and fields.get(k) and old[k] != fields[k] for k in ('tenor', 'funding_direction')
            ):
                break
            previous = (revision.get('field_sources') or {}).get(key) or {}
            source = _quote_side(previous, state, message)
            if source in ('sent', 'received') and source != side:
                row[other + suffix] = old[key]
                break
    # 对面只承接部分数量时，原报价方报过的总量和利率仍是事实。
    # 只画在有证据的一侧，绝不把未达成的报价当作成交条件。
    ref = source_quote_id(item)
    if not ref:
        return
    quote = next((q for q in state.get('quotes') or [] if q.get('quote_id') == ref), None)
    if (not quote or quote.get('status') in ('withdrawn', 'cancelled') or quote.get('superseded_by_quote_id')
            or quote.get('source_text_complete') is False or quote.get('condition_evaluation_required')):
        return
    prior = quote.get('fields') or {}
    if any(not fields.get(k) or fields[k] != prior.get(k) for k in ('tenor', 'funding_direction')):
        return
    side = {'sent': 'our_', 'received': 'counter_'}.get(quote.get('message_direction'))
    if side:
        for key, suffix in (('rate_pct', 'rate'), ('amount_wan', 'amount')):
            # 单独承价不代表本次还承接该档的全部库存。部分承接有本次数量，仍保留原报量。
            if key == 'amount_wan' and fields.get('amount_wan') is None and not item.get('source_quote_id'):
                continue
            if row.get(side + suffix) is None and prior.get(key) is not None:
                row[side + suffix] = prior[key]


def _business_prices(item, state, message, *, deal=False, prices=None):
    if prices is None:
        prices = {}
        fill_price_sides(prices, item, state, message, deal=deal)
    return {
        'our_rate_pct': format_repo_rate(prices.get('our_rate')),
        'our_amount_wan': prices.get('our_amount'),
        'counter_rate_pct': format_repo_rate(prices.get('counter_rate')),
        'counter_amount_wan': prices.get('counter_amount'),
    }


def build_repo_business_rows(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any] | None = None,
    parser_trace: dict[str, Any] | None = None,
    review_flags: list[dict[str, Any]] | None = None,
    es_resolved: dict[str, Any] | None = None,
    projected_prices: dict[str, dict] | None = None,
) -> list[dict[str, Any]]:
    """将资金单轮解析结果转化为精简业务可感知记录列表（含模糊匹配标准化产品户、资管计划、机构、债券代码）。"""
    msg = message or {}
    raw_txt = str(msg.get('raw_text') or '').strip()
    direction = str(msg.get('message_direction') or 'received').strip().lower()
    is_sent = (direction == 'sent')
    actor_lbl = '我方' if is_sent else '对方'
    mid = str(msg.get('message_id') or engine_result.get('message_id') or '')
    changes = list(engine_result.get('changes') or [])
    collaterals = list(engine_result.get('collateral_results') or [])
    if money_effect_blocked(engine_result):
        return []

    if re.match(r'^\s*\[withdraw msg\]', raw_txt, re.I) and not (engine_result.get('deal_results') or []) and not changes:
        return []

    es_info = es_resolved or engine_result.get('es_entity_recognitions') or {}
    state = engine_result.get('state') or {}
    prices = projected_prices or {}

    def account_codes(fields):
        ours = account_binding(es_info, 'our_account', fields.get('our_account_raw'))
        if fields.get('counterparty_account_raw'):
            peer = account_binding(es_info, 'counterparty_account', fields['counterparty_account_raw'])
        else:
            peer = account_binding(es_info, 'counterparty_institution', fields.get('counterparty_institution_raw'))
        return str(ours.get('code') or ''), str(peer.get('code') or '')

    def linked_collaterals(iid):
        return [c for c in collaterals if iid and collateral_inquiry_id(msg, state, engine_result, c) == iid]

    trace = parser_trace or {}
    fast_path = bool(trace.get('fast_path', True))
    fast_label = '纯规则直出' if fast_path else '大模型辅助'

    all_flags = list(review_flags or []) + list(trace.get('risk_flags') or [])
    seen_fcodes: list[str] = []
    for fl in all_flags:
        if isinstance(fl, dict) and fl.get('code') and fl.get('source') != 'bond_identity':
            c_str = str(fl['code'])
            if fl.get('field'):
                c_str = f"{c_str}({fl['field']})"
            if c_str not in seen_fcodes:
                seen_fcodes.append(c_str)
    risk_text = '; '.join(seen_fcodes)

    rows: list[dict[str, Any]] = []

    state_inqs = list(state.get('inquiries') or engine_result.get('current_results') or [])
    by_id = {item['inquiry_id']: item for item in state_inqs if isinstance(item, dict) and item.get('inquiry_id')}

    # 1. 成交记录（独立 deal_id rd-... != inquiry_id i-...）
    deal_inq_ids: set[str] = set()
    for d in engine_result.get('deal_results') or []:
        if not isinstance(d, dict):
            continue
        df = d.get('fields') or {}
        d_status = str(d.get('status') or 'confirmed')
        if d_status in ('withdrawn', 'cancelled'):
            sub = '撤销成交'
        elif int(d.get('version') or 1) > 1 or d.get('is_modified'):
            sub = '修改成交'
        else:
            sub = '新增成交'
        if d.get('inquiry_id'):
            deal_inq_ids.add(str(d['inquiry_id']))
        f_dir = str(df.get('funding_direction') or '')
        r_dir = str(df.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else '')))
        rate_v = format_repo_rate(df.get('rate_pct'))
        amt_v = df.get('amount_wan')
        cp_disp = df.get('counterparty_account_raw') or df.get('counterparty_institution_raw') or ''
        our_std_code, cp_std_code = account_codes(df)
        rows.append({
            'intent_category': '成交',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': df.get('tenor') or '',
            **_business_prices(by_id.get(d.get('inquiry_id'), {}), state, msg, deal=True, prices=prices.get(d.get('deal_id'))),
            'deal_id': d.get('deal_id') or '',
            'inquiry_id': d.get('inquiry_id') or '',
            'deal_amount_wan': amt_v,
            'deal_rate_pct': rate_v,
            'our_account': df.get('our_account_raw') or '',
            'our_account_code': our_std_code,
            'counterparty_name': cp_disp,
            'counterparty_code': cp_std_code,
            # 清算三要素原样透传，缺失留空，与询价行同口径，不伪造 T+0（2026-12-22 规范 §2）。
            'settlement_speed': df.get('settlement_speed') or '',
            **{k: df[k] for k in ('settlement_raw', 'settlement_base_date') if k in df},
            'collateral_summary': df.get('collateral_summary') or _summarize_collateral(df, linked_collaterals(d.get('inquiry_id'))),
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    # 2. 询价记录（新增 / 修改 / 撤销）
    changed_inq_events = {
        str(ch.get('inquiry_id')): str(ch.get('event_type') or '')
        for ch in changes
        if isinstance(ch, dict) and ch.get('inquiry_id')
    }
    ack = (engine_result.get('message_analysis') or {}).get('ack_resolution') or {}
    for inq in state_inqs:
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        ev_kind = changed_inq_events.get(iid, '')
        acknowledged = (ack.get('kind') == 'modification' and ack.get('effect') == 'already_applied'
                        and ack.get('inquiry_id') == iid)
        is_touched = acknowledged or bool(ev_kind) or str(inq.get('updated_message_id') or '') == mid or str(inq.get('created_message_id') or '') == mid
        if not is_touched or pending_amendment(inq, state):
            continue
        inf = inq.get('fields') or {}
        st_val = str(inq.get('status') or 'draft')
        if acknowledged:
            sub = f'{actor_lbl}确认修改'
        elif st_val == 'cancelled' or ev_kind == 'cancel':
            sub = f'{actor_lbl}撤销询价'
        elif ev_kind == 'open' or (str(inq.get('created_message_id') or '') == mid and int(inq.get('version') or 1) <= 1):
            sub = f'{actor_lbl}新增询价'
        else:
            sub = f'{actor_lbl}修改询价'
        f_dir = str(inf.get('funding_direction') or '')
        r_dir = str(inf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else '')))
        our_std_code, cp_std_code = account_codes(inf)
        rows.append({
            'intent_category': '询价',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': inf.get('tenor') or '',
            **_business_prices(inq, state, msg, prices=prices.get(iid)),
            'deal_id': '',
            'inquiry_id': iid,
            'deal_amount_wan': None,
            'deal_rate_pct': None,
            'our_account': inf.get('our_account_raw') or '',
            'our_account_code': our_std_code,
            'counterparty_name': inf.get('counterparty_account_raw') or inf.get('counterparty_institution_raw') or '',
            'counterparty_code': cp_std_code,
            'settlement_speed': inf.get('settlement_speed') or '',
            **{k: inf[k] for k in ('settlement_raw', 'settlement_base_date') if k in inf},
            'collateral_summary': _summarize_collateral(inf, linked_collaterals(iid)),
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    # 3. 市场行情广播记录
    for q in engine_result.get('quote_results') or []:
        if not isinstance(q, dict) or pending_amendment(q, state):
            continue
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        f_dir = str(qf.get('funding_direction') or '')
        r_dir = str(qf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else '')))
        sub = '我方发布行情' if is_sent else '对方发布行情'
        rows.append({
            'intent_category': '行情',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': qf.get('tenor') or ','.join(qf.get('tenor_options') or []),
            **_business_prices(q, state, msg, prices=prices.get(q.get('quote_id'))),
            'deal_id': '',
            'inquiry_id': '',
            'deal_amount_wan': None,
            'deal_rate_pct': None,
            'our_account': '',
            'our_account_code': '',
            'counterparty_name': '',
            'counterparty_code': '',
            'settlement_speed': qf.get('settlement_speed') or '',
            **{k: qf[k] for k in ('settlement_raw', 'settlement_base_date') if qf.get(k)},
            'collateral_summary': _summarize_collateral(qf),
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    return rows
