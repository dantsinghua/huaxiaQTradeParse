"""资金（回购）业务可感知输出提取与跑批表样标准化（纯标准库）。"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
import re
from typing import Any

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


def build_repo_business_rows(
    engine_result: dict[str, Any],
    *,
    message: dict[str, Any] | None = None,
    parser_trace: dict[str, Any] | None = None,
    review_flags: list[dict[str, Any]] | None = None,
    es_resolved: dict[str, Any] | None = None,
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

    if re.match(r'^\s*\[withdraw msg\]', raw_txt, re.I) and not (engine_result.get('deal_results') or []) and not changes:
        return []

    es_info = es_resolved or engine_result.get('es_entity_recognitions') or {}
    raw_our_ent = es_info.get('our_account_entity')
    raw_cp_ent = es_info.get('counterparty_account_entity')
    raw_cp_inst = es_info.get('counterparty_institution_entity')
    our_ent = raw_our_ent if (isinstance(raw_our_ent, dict) and raw_our_ent.get('match_status') != 'ambiguous') else {}
    cp_ent = raw_cp_ent if (isinstance(raw_cp_ent, dict) and raw_cp_ent.get('match_status') != 'ambiguous') else {}
    cp_inst_ent = raw_cp_inst if (isinstance(raw_cp_inst, dict) and raw_cp_inst.get('match_status') != 'ambiguous') else {}

    our_std_code = str(our_ent.get('code') or '')
    cp_std_code = str(cp_ent.get('code') or cp_inst_ent.get('code') or '')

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
        rows.append({
            'intent_category': '成交',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': df.get('tenor') or '',
            'our_rate_pct': rate_v,
            'our_amount_wan': amt_v,
            'counter_rate_pct': rate_v,
            'counter_amount_wan': amt_v,
            'deal_id': d.get('deal_id') or '',
            'inquiry_id': d.get('inquiry_id') or '',
            'deal_amount_wan': amt_v,
            'deal_rate_pct': rate_v,
            'our_account': df.get('our_account_raw') or str(our_ent.get('full_name') or ''),
            'our_account_code': our_std_code,
            'counterparty_name': cp_disp or str(cp_ent.get('full_name') or cp_inst_ent.get('full_name') or ''),
            'counterparty_code': cp_std_code,
            'settlement_speed': df.get('settlement_speed') or 'T+0',
            'collateral_summary': df.get('collateral_summary') or _summarize_collateral(df, collaterals),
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
    state_inqs = list(((engine_result.get('state') or {}).get('inquiries')) or engine_result.get('current_results') or [])
    for inq in state_inqs:
        if not isinstance(inq, dict):
            continue
        iid = str(inq.get('inquiry_id') or '')
        ev_kind = changed_inq_events.get(iid, '')
        is_touched = bool(ev_kind) or str(inq.get('updated_message_id') or '') == mid or str(inq.get('created_message_id') or '') == mid
        if not is_touched:
            continue
        inf = inq.get('fields') or {}
        st_val = str(inq.get('status') or 'draft')
        if st_val == 'cancelled' or ev_kind == 'cancel':
            sub = f'{actor_lbl}撤销询价'
        elif ev_kind == 'open' or (str(inq.get('created_message_id') or '') == mid and int(inq.get('version') or 1) <= 1):
            sub = f'{actor_lbl}新增询价'
        else:
            sub = f'{actor_lbl}修改询价'
        f_dir = str(inf.get('funding_direction') or '')
        r_dir = str(inf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else '')))
        rate_v = format_repo_rate(inf.get('rate_pct'))
        amt_v = inf.get('amount_wan')
        f_sources = inq.get('field_sources') or {}
        rate_from_quote = (f_sources.get('rate_pct') or {}).get('kind') == 'matched_quote'
        our_rate = rate_v if (is_sent or not rate_from_quote) else rate_v
        cnt_rate = rate_v if (not is_sent or rate_from_quote) else None
        rows.append({
            'intent_category': '询价',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': inf.get('tenor') or '',
            'our_rate_pct': our_rate if f_dir else None,
            'our_amount_wan': amt_v if is_sent or inf.get('our_account_raw') else None,
            'counter_rate_pct': cnt_rate,
            'counter_amount_wan': amt_v if not is_sent and not inf.get('our_account_raw') else None,
            'deal_id': '',
            'inquiry_id': iid,
            'deal_amount_wan': None,
            'deal_rate_pct': None,
            'our_account': inf.get('our_account_raw') or str(our_ent.get('full_name') or ''),
            'our_account_code': our_std_code,
            'counterparty_name': inf.get('counterparty_account_raw') or inf.get('counterparty_institution_raw') or str(cp_ent.get('full_name') or ''),
            'counterparty_code': cp_std_code,
            'settlement_speed': inf.get('settlement_speed') or 'T+0',
            'collateral_summary': _summarize_collateral(inf, collaterals),
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    # 3. 市场行情广播记录
    for q in engine_result.get('quote_results') or []:
        if not isinstance(q, dict):
            continue
        qf = q.get('fields') if isinstance(q.get('fields'), dict) else q
        f_dir = str(qf.get('funding_direction') or '')
        r_dir = str(qf.get('huaxia_repo_direction') or ('正回购' if f_dir == '借' else ('逆回购' if f_dir == '出' else '')))
        rate_v = format_repo_rate(qf.get('rate_pct'))
        amt_v = qf.get('amount_wan')
        sub = '我方发布行情' if is_sent else '对方发布行情'
        rows.append({
            'intent_category': '行情',
            'sub_intent': sub,
            'our_direction': f_dir,
            'repo_direction': r_dir,
            'tenor': qf.get('tenor') or ','.join(qf.get('tenor_options') or []),
            'our_rate_pct': rate_v if is_sent else None,
            'our_amount_wan': amt_v if is_sent else None,
            'counter_rate_pct': rate_v if not is_sent else None,
            'counter_amount_wan': amt_v if not is_sent else None,
            'deal_id': '',
            'inquiry_id': '',
            'deal_amount_wan': None,
            'deal_rate_pct': None,
            'our_account': '',
            'our_account_code': '',
            'counterparty_name': '',
            'counterparty_code': '',
            'settlement_speed': 'T+0',
            'collateral_summary': _summarize_collateral(qf),
            'fast_path': fast_path,
            'fast_path_label': fast_label,
            'risk_flags': list(seen_fcodes),
            'risk_flags_text': risk_text,
        })

    return rows
