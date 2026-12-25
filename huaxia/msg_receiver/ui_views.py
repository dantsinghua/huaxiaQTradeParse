"""现券（spot_bond）与资金（money_market）UI 展示视图投影。"""

from __future__ import annotations

from huaxia.bond_identity import bond_code_parts, bond_risk_text, bound_bond_entity
from huaxia.bond_parser import format_epoch_ms
from huaxia.identity import message_counterparty_org, slot_entity_matches
from huaxia.money_brokers import broker_label_id, broker_name
from huaxia.money_fields import money_view_rows
from huaxia.msg_receiver.common import (
    DEAL_STAGE_LABELS_CN,
    MONEY_FIELD_LABELS_CN,
    MONEY_INTENT_LABELS_CN,
    MONEY_STATUS_LABELS_CN,
)
from huaxia.persistence import inquiry_turn_status, merge_inquiry_results
from huaxia.repo_parser.collateral_binding import collateral_inquiry_id, collateral_warnings
from huaxia.repo_parser.fuzzy_enrichment import account_binding
from huaxia.repo_parser.money_rows import collateral_turn_records, displayed_bond, project_money_rows
from huaxia.spot_bond_context import SPOT_INTENT_LABELS_CN, is_market_quote_intent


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
        is_indep = q.get('independent_offer') is True
        if is_indep:
            ticket['independent_offer'] = True
        for k in ('ticket_condition', 'ticket_label', 'max_ticket_exclusive_wan'):
            if k in qf and qf[k] is not None:
                ticket[k] = qf[k]
        fallback = {} if is_indep else q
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
