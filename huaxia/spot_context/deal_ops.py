"""现券上下文引擎：口头拍板成交、正式成交回单入账、确认链与撤单处理。"""
from __future__ import annotations

from decimal import Decimal
import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, CONDITIONAL_RE, CONFIRM_NEGATION_GUARD_RE, COUNTER_GVN_CONFIRM_RE, ORAL_DONE_RE,
        QUESTION_MARKER_RE, _AMEND_REFUSAL, _CHAIN_BROKER_STAGES, _CHAIN_ROBOT_STAGES, _NEW_INQUIRY_VOLUME_RE,
        _NEW_TRADE_RE, _OFFER_PRICE_KEYS, _REF_SIZE, _is_trial_price, _norm_bond_name_key, _norm_compare_text,
        _set_size_parts, _strip_confirm_decor, enrich_delivery_date_fields, extract_identity_profile,
        format_deal_price_display, norm_spot_text, split_code_market,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _agreement_conflict, _alloc_id, _bound_institution, _business_date, _deal_bond_same,
        _deal_chain, _deal_for_inquiry, _deal_message_time, _deal_on_message_day, _dialog_institution,
        _enrich_inquiry_bid_ofr_highlight, _field_anchor_key, _inquiry_by_id, _inquiry_has_deal,
        _inquiry_on_message_day, _is_focus_closed, _link_message_entity, _live_deals, _message_epoch_hours,
        _norm_cp_name, _norm_deal_bond_name, _norm_settlement_key, _num_close, _opposite_institution_conflict,
        _remember_new_deal, _restore_booked_inquiry, _same_recent_dialog, _set_focus, _settlement_conflict,
        _supplement_ticket_prices, _sync_closed_size, _ticket_institution, _upsert_bond_anchor,
        _valid_trade_size,
    )
    from huaxia.spot_context.reference_ctx import (
        _ack_core, _bond_identity_keys, _build_reference_context, _lot_is_referenced, _lot_reference_ids,
        _mentioned_bond_keys, _recent_context_source, _reply_deals, _reply_targets_deal, _source_bond_keys,
    )
    from huaxia.spot_context.inquiry_ops import (
        _deal_fallback_inquiry_candidates, _inquiry_lot, _record_amendment, _ticket_inquiry_price_matches,
    )
    from huaxia.spot_context.amend_ops import (
        _amendment_name_matches, _apply_deal_amendment, _confirm_deal_revision, _deal_products,
        _map_ticket_parties, _product_key, _ticket_amend_target, _ticket_identity_matches,
    )

def _invalid_acceptance_size(text: str, amount: float | None) -> bool:
    """在扣除券名、期限、清算等要素后校验确认量。错量不得退化为接受全量。"""
    if amount is not None and amount <= 0:
        return True
    if amount is None and (done := ORAL_DONE_RE.fullmatch(_strip_confirm_decor(text))) and (done[1] or done[2]):
        return True
    if re.search(rf'(?:[-−－—–负~～]|{_REF_SIZE}\s*(?:至|到|或(?:者)?|/))\s*{_REF_SIZE}', text, re.I):
        return True
    return amount is None and bool(re.search(r'(?<![\d.])0(?:\d*|\.0+)(?![\d.])', text))


def _renewed_counter_price(state, message, line, inquiry, previous_quote_id=...):
    """同一对手刚发完唯一正式回单，又明确给出同券追加量。只沿用已双重核实的同侧收益率。"""
    f = inquiry['fields']
    ids = state.get('seen_message_ids') or []
    if (len(ids) < 2 or message.get('message_direction') != 'received'
            or message.get('conversation_type') == 'group' or not f.get('counter_volume_wan')
            or any(f.get('counter_' + k) is not None for k in _OFFER_PRICE_KEYS)
            or not re.fullmatch(r'(?:还有|另有|追加|再(?:出|给)|继续出)\s*\d+(?:\.\d+)?\s*(?:万|亿|kw?|w|e)?[了哈呀~～。!！\s]*', line, re.I)):
        return
    prior = (state.get('sources') or {}).get(ids[-2]) or {}
    stamp, previous = (_message_epoch_hours(x.get('message_time')) for x in (message, prior))
    if (not message.get('sender_id') or prior.get('sender_id') != message['sender_id']
            or prior.get('message_direction') != 'received' or prior.get('withdrawn')
            or _business_date(prior) != _business_date(message) or stamp is None or previous is None
            or not 0 <= (stamp - previous) * 3600 <= 300):
        return
    deals = [d for d in _live_deals(state) if d.get('status') == 'confirmed' and _deal_chain(d)
             and _deal_chain(d)[-1].get('message_id') == ids[-2]]
    if len(deals) != 1:
        return
    d = deals[0]
    df = d['fields']
    # 上笔回单和原盘口仅用于交叉核对。新询价保留本句新增量，不继承旧档编号或盘口量。
    if previous_quote_id is ...:
        # 兼容旧版四参调用。仅允许已有的明确同侧快照与回单交叉核对。工作流总是显式传入原档号。
        side = f.get('counter_market_quote_side')
        price = f.get('counter_market_'+side+'_yield_pct') if side in ('bid','ofr') else None
    else:
        parent = _inquiry_by_id(state, d.get('inquiry_id'))
        if not previous_quote_id or not parent or previous_quote_id not in (parent.get('related_quote_ids') or ()):
            return
        quotes = [q for q in state.get('quotes') or () if q.get('quote_id') == previous_quote_id
                  and q.get('message_direction')=='received' and q.get('status') not in ('cancelled','withdrawn')]
        if len(quotes)!=1 or not _deal_bond_same(df,quotes[0]['fields']):
            return
        market = quotes[0]['fields']
        side = market.get('quote_side')
        price = market.get(side+'_yield_pct') if side in ('bid','ofr') else None
    our = {'bid': 'ofr', 'ofr': 'bid'}.get(side)
    if (not our or our != df.get('our_direction') or f.get('our_direction') not in (None, our)
            or not _deal_bond_same(f, df) or not _deal_on_message_day(state, d, message)
            or not _num_close(df.get('yield_pct'), price)
            or df.get('yield_pct') is None):
        return
    f.update(our_direction=our, our_direction_source='counter_quote', counter_price_form='收益率',
             counter_yield_pct=df['yield_pct'], counter_price_source_deal_id=d['deal_id'])
    inquiry['firm_counter_yield_pct'] = df['yield_pct']


def _tranche_offer(state: dict, amount: float | None, line: str) -> dict | None:
    """对手明确先成交一部分，本方紧接着独立报出另一数量。沿用券，不回写原成交。"""
    mids = state.get('seen_message_ids') or []
    if (not amount or amount <= 0 or len(mids) < 2 or CONFIRM_NEGATION_GUARD_RE.search(line)
            or not re.search(r'可以\s*\d|\d\s*可以', line)):
        return None
    prior = (state.get('sources') or {}).get(mids[-2]) or {}
    if prior.get('message_direction') != 'received':
        return None
    core = _strip_confirm_decor(norm_spot_text(prior.get('raw_text') or ''))
    if '先' not in core or not ORAL_DONE_RE.fullmatch(core):
        return None
    linked = (state.get('message_quote_links') or {}).get(mids[-2]) or []
    recent = [d for d in _live_deals(state) if d.get('deal_id') in linked]
    if (len(recent) != 1 or _num_close(amount, recent[0]['fields'].get('volume_wan'))
            or prior.get('has_reference')):
        return None
    selected = _inquiry_by_id(state, recent[0].get('inquiry_id'))
    if not selected:
        return None
    # 上轮对别的未结询价有明确报价或选择时，不能抢占其焦点。
    others = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
    if len(others) == 1 or any(i.get('updated_turn_seq', 0) >= selected.get('updated_turn_seq', 0) for i in others):
        return None
    return recent[0]


def _record_priced_deal(state, message, report, reference, quote, deals, items, targets, issues):
    """保留明示成交价。仅唯一未结询价具备方向和数量时才产生带编号的口头成交。"""
    mid = message['message_id']
    refs = _lot_reference_ids(message, reference)
    previous = _recent_context_source(state, mid) or {}
    state['sources'][mid]['reported_yield_pct'] = report['yield_pct']
    if report.get('multiple_bonds'):
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
        return
    if refs and not quote:
        quoted = [q for q in state['quotes'] if q['quote_id'] in refs and q.get('status') == 'active']
        if len(quoted) == 1:
            quote = quoted[0]
    if quote and not (report['bond_code'] or report['bond_name']):
        for key in ('bond_code', 'bond_name', 'market'):
            report[key] = quote['fields'].get(key)
    named = bool(report['bond_code'] or report['bond_name'])
    choices = [
        i for i in _active_inquiries(state)
        if not _is_focus_closed(state, i)
        and (not named or _deal_bond_same(i['fields'], report))
        and (not (refs or reference.get('has_reference')) or _lot_is_referenced(i, refs))
    ]
    if (not named and not refs and not reference.get('has_reference')
            and _num_close(previous.get('reported_yield_pct'), report['yield_pct'])
            and not any(_num_close(i['fields'].get(k), report['yield_pct']) for i in choices
                        for k in ('yield_pct', 'counter_yield_pct'))):
        # 连续复述同一个成交价不能把未报该价的另一券也拍板。未结询价焦点仍然保留。
        choices = []
    if len(choices) > 1:
        same_price = [i for i in choices if any(
            _num_close(i['fields'].get(k), report['yield_pct']) for k in ('yield_pct', 'counter_yield_pct')
        )]
        if len(same_price) == 1:
            choices = same_price
    if len(choices) != 1:
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
        return
    inq = choices[0]
    f = inq['fields']
    for key in ('bond_code', 'market', 'bond_name', 'our_direction'):
        if f.get(key):
            report[key] = f[key]
    own = f.get('volume_wan')
    counter = f.get('counter_volume_wan')
    size = own if own is not None else counter
    if own is not None and counter is not None and not _num_close(own, counter):
        # 盘口量是可供上限。只有已明确的本方委托能在同侧报价容量内完整执行，才能沿用委托量。
        leg = 'ofr' if f.get('our_direction') == 'bid' else 'bid'
        if not (inq.get('created_by_our') and 0 < own < counter
                and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                and _num_close(counter, f.get('counter_market_' + leg + '_volume_wan'))):
            size = None
    if (not (report.get('bond_code') or report.get('bond_name')) or f.get('our_direction') not in ('bid', 'ofr')
            or f.get('our_direction_source') == 'default_bid'
            or not size or size <= 0):
        issues.append({'message_id': mid, 'code': 'INCOMPLETE_DEAL_TERMS'})
        return
    before = dict(f)
    for k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
        f[k] = None
    f.update(yield_pct=report['yield_pct'], counter_yield_pct=report['yield_pct'],
             our_price_form='收益率', counter_price_form='收益率', price_notation='ABSOLUTE')
    _enrich_inquiry_bid_ofr_highlight(inq)
    inq.pop('has_pending_ask', None)
    inq.update(updated_message_id=mid, updated_turn_seq=state['turn_seq'], version=inq['version'] + 1)
    inq['source_message_ids'].append(mid)
    _link_message_entity(state, mid, inq['inquiry_id'])
    targets.append(inq['inquiry_id'])
    deal = _emit_oral_done_deal(state, inq, None, message, deals, items, message['raw_text'],
                                explicit_volume_wan=size, proposal=before)
    report['deal_id'] = deal['deal_id']
    items.append(copy.deepcopy(inq))


def _gvn_accepts_our_single_bid(state: dict, inq: dict, message: dict) -> bool:
    """对手 GVN 须承接本方唯一一笔确定买价和量。中文“给你”按原 B3 只拍板。"""
    # 对原消息整句复核，不能让模型提示或去除否定、条件后的分句触发成交。
    core = _strip_confirm_decor(_ack_core(message.get('raw_text') or ''))
    if not COUNTER_GVN_CONFIRM_RE.fullmatch(core) or not re.search(r'(?<![a-z])(?:gvn|given)(?![a-z])', core, re.I):
        return False
    f = inq['fields']
    if (inq.get('status') not in ('inquiring', 'negotiating') or inq.get('last_proposer') != 'our'
            or inq.get('has_pending_ask') or f.get('our_direction') != 'bid'
            or not (f.get('bond_code') or f.get('bond_name')) or not f.get('volume_wan')
            or f.get('filled_volume_wan') or not any(f.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price'))):
        return False
    recent = state.get('seen_message_ids') or []
    if len(recent) < 2 or recent[-2] != inq.get('updated_message_id'):
        return False
    source = state.get('sources', {}).get(recent[-2]) or {}
    if (source.get('message_direction') != 'sent' or not _same_recent_dialog(source, message, allow_undated=True)
            or (source.get('sender_id') and source['sender_id'] == message.get('sender_id'))
            or any(i is not inq and not _is_focus_closed(state, i) for i in _active_inquiries(state))):
        return False
    offer = _ack_core(source.get('raw_text') or '')
    if (QUESTION_MARKER_RE.search(offer) or CONDITIONAL_RE.search(offer) or ACK_CTX_NEGATION_RE.search(offer)
            or _is_trial_price(offer) or re.search(r'问问|问下|问一下|看看|意向|参考|试探', offer)):
        return False
    return all(f.get('counter_' + key) is None or _num_close(f.get('counter_' + key), f.get(key))
               for key in ('yield_pct', 'net_price', 'full_price', 'volume_wan'))


def _inquiry_counterparty(fields: dict, message: dict) -> tuple[str | None, bool]:
    """沿用询价记录的来源。兼容旧的行情转询价只写入会话对手名、漏记来源的状态。"""
    name = fields.get('counterparty_institution_raw')
    peer = message.get('counterparty_name')
    if not name:
        return peer, bool(peer)
    return name, bool(fields.get('counterparty_institution_from_session', name == peer))


def _ticket_party_fits_inquiry(inquiry: dict, ticket: dict, message: dict) -> bool:
    # 明确的会话机构从询价开始生效。没有这列的历史分笔仍可由不同产品账户补足剩余量。
    if not _dialog_institution(message) and not (inquiry.get('status') == 'matched' and inquiry.get('deal_locked')):
        return True
    name, from_session = _inquiry_counterparty(inquiry['fields'], message)
    return not _opposite_institution_conflict(
        {'counterparty_name': name, 'counterparty_from_session': from_session}, ticket, message,
    )


def _accepted_quote_id(state, order, message):
    """承接明确原档；多档关联不能以列表最后一项代替真实报价依据。"""
    links = order.get('related_quote_ids') or ()
    refs = _lot_reference_ids(message,_build_reference_context(state,message))
    candidates = [q for q in links if q in refs]
    if len(candidates)==1:
        return candidates[0]
    current = order['fields'].get('counter_market_quote_id')
    if current in links:
        return current
    return links[0] if len(links)==1 else None


def _proposal_snapshot(fields):
    """保留成交前双方报价，供同一笔成交的后续确认与改量核对。"""
    return {k: copy.deepcopy(fields[k]) for k in (
        'our_direction', 'our_price_form', 'yield_pct', 'net_price', 'full_price', 'volume_wan',
        'volume_parts_wan', 'counter_price_form', 'counter_yield_pct', 'counter_net_price',
        'counter_full_price', 'counter_volume_wan', 'counter_volume_parts_wan',
    ) if fields.get(k) is not None}


def _close_inquiry_amount(order, quantity, *, formal, stated):
    """一笔成交关闭一次询价。原始报价与本次成交量分开保存，不把差额挂回去。"""
    f = order['fields']
    if quantity and (not order.get('deal_locked') or f.get('volume_wan') is None):
        if not _num_close(f.get('volume_wan'), quantity):
            f.pop('volume_parts_wan', None)
        f['volume_wan'] = quantity
    # 兼容旧页面字段，表示这笔交易的确认量，不用于匹配或计算下一笔。
    if stated and quantity:
        f['filled_volume_wan'] = quantity
    f['remaining_volume_wan'] = 0.0
    if order.get('status') != 'expired':
        order['status'] = 'filled' if formal else 'matched'
    order['deal_locked'] = True
    order.pop('pending_partial', None)
    _enrich_inquiry_bid_ofr_highlight(order)


def _emit_oral_done_deal(
    state: dict,
    inq: dict,
    anc: dict | None,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    evidence_text: str,
    *,
    explicit_volume_wan: float | None = None,
    proposal: dict | None = None,
    accepted_yield: float | None = None,
) -> dict | None:
    """K5 / R7 B5: 口头 done / 成交确认时独立生成成交单（新 deal_id != inquiry_id），成交价量取最后提案方，绝不回写覆盖询价单价量。"""
    mid = message['message_id']
    # 本笔已确认。普通复述不另开单，明确新成交另行分配独立编号。
    prior_deal = next((d for d in reversed(state.get('deals') or [])
                       if d.get('inquiry_id') == inq['inquiry_id']
                       and d.get('status') not in ('withdrawn', 'cancelled')), None)
    if prior_deal:
        state['last_closed_inquiry_id'] = inq['inquiry_id']
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        _set_focus(state, None)
        current_items.append(copy.deepcopy(prior_deal))
        _link_message_entity(state, mid, prior_deal['deal_id'])
        return prior_deal
    f = inq['fields']
    our_dir = f.get('our_direction')
    if our_dir not in ('bid', 'ofr') or f.get('our_direction_source') == 'default_bid':
        return None
    deal_id = _alloc_id(state, 'deal', 'bd')
    ex_flag = (
        '行权' if '行权' in (evidence_text or '')
        else ('到期' if re.search(r'到期(?:\s|$|[)）,，*])', evidence_text or '') else f.get('exercise_flag'))
    )
    tenor = f.get('tenor_raw') or (anc or {}).get('tenor_raw')
    clearing = f.get('settlement_raw')
    cp_name, cp_from_session = _inquiry_counterparty(f, message)
    canon_name = (extract_identity_profile(message, state).get('canonical_name') or '华夏理财')
    rel_qid = _accepted_quote_id(state,inq,message)
    src, other = ('counter_', '') if inq.get('last_proposer') == 'counter' else ('', 'counter_')
    deal_v = explicit_volume_wan if explicit_volume_wan is not None else f.get(src + 'volume_wan')
    if deal_v is None:
        deal_v = f.get(other + 'volume_wan')
    # 仅报量时才整组回落到另一侧，不逐字段拼接两笔不同的报价。
    if not any(f.get(src + key) is not None for key in _OFFER_PRICE_KEYS):
        src = other
    deal_y, deal_net, deal_full = (f.get(src + key) for key in _OFFER_PRICE_KEYS)
    p_form_hint = f.get('counter_price_form' if src else 'our_price_form')
    if accepted_yield is not None:
        deal_y, deal_net, deal_full, p_form_hint = accepted_yield, None, None, '收益率'
    p_form, _pv, p_disp = format_deal_price_display(
        deal_y,
        net_price=deal_net,
        full_price=deal_full,
        price_form=p_form_hint,
    )
    deal_fields = {
        'confirmation_stage': 'oral_done',
        'broker_raw': f.get('broker_raw'),
        'leg_no': None,
        'tenor_raw': tenor,
        'bond_code': f.get('bond_code'),
        'market': f.get('market'),
        'bond_name': f.get('bond_name'),
        'yield_pct': deal_y,
        'exercise_flag': ex_flag,
        'exercise_type': ex_flag,
        'is_exercise': True if ex_flag == '行权' else (False if ex_flag == '到期' else None),
        'net_price': deal_net,
        'full_price': deal_full,
        'price_form': p_form,
        'price_display': p_disp,
        'volume_wan': deal_v,
        'settlement_raw': clearing,
        'clearing_time': clearing,
        'seller_raw': (cp_name if our_dir == 'bid' else (canon_name if our_dir == 'ofr' else None)),
        'buyer_raw': (canon_name if our_dir == 'bid' else (cp_name if our_dir == 'ofr' else None)),
        'counterparty_name': cp_name,
        'counterparty_from_session': cp_from_session,
        **{key: f[key] for key in ('our_account_raw', 'counterparty_account_raw') if f.get(key)},
        'our_direction': our_dir,
        'our_direction_cn': ('买入(收券)' if our_dir == 'bid' else ('卖出(出券)' if our_dir == 'ofr' else None)),
    }
    for prefix in (src, other):
        parts = f.get(prefix + 'volume_parts_wan')
        if parts and _num_close(sum(parts), deal_v):
            _set_size_parts(deal_fields, parts)
            break
    enrich_delivery_date_fields(deal_fields, message.get('message_time'))
    deal_entity = {
        'deal_id': deal_id,
        'version': 1,
        'inquiry_id': inq['inquiry_id'],
        'quote_id': rel_qid,
        'status': 'matched',
        'source_message_id': mid,
        'confirmation_stage': 'oral_done',
        'confirmation_chain': [{'stage': 'oral_done', 'message_id': mid}],
        'fields': deal_fields,
        'evidence_text': evidence_text,
    }
    deal_entity['proposal_before_confirmation'] = _proposal_snapshot(proposal if proposal is not None else f)
    stated = bool(explicit_volume_wan is not None and any(v is not None for v in (deal_y, deal_net, deal_full)))
    if deal_v:
        deal_entity['credited_volume_wan' if stated else 'reserved_volume_wan'] = deal_v
    inq['closed_deal_id'] = deal_id
    _close_inquiry_amount(inq, deal_v, formal=False, stated=stated)
    state['last_closed_inquiry_id'] = inq['inquiry_id']
    state['last_closed_deal_id'] = deal_id
    state['last_closed_turn_seq'] = state.get('turn_seq', 0)
    state['last_closed_stage'] = 'oral_done'
    _set_focus(state, None)
    state['deals'].append(deal_entity)
    _remember_new_deal(state, deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    return deal_entity


def _confirmed_receipt_target(state, candidates, ticket, message):
    """双方在本日已明确点名确认且原询价无价量，仅以本日首张完整单补足价量。"""
    if (len(candidates) != 1 or message.get('conversation_type') == 'group'
            or ticket.get('confirmation_stage') != 'broker_ticket'
            or not ticket.get('bond_code') or not ticket.get('bond_name')
            or not ticket.get('volume_wan') or not any(ticket.get(k) is not None for k in _OFFER_PRICE_KEYS)):
        return None
    order = candidates[0]
    f = order['fields']
    src = state['sources'].get(order.get('unpriced_proposal_message_id'))
    ack = state['sources'].get(order.get('unpriced_ack_message_id'))
    if (not src or not ack or order.get('unpriced_ack_version') != order.get('version')
            or order.get('updated_message_id') != src['message_id']
            or {src.get('message_direction'), ack.get('message_direction')} != {'sent', 'received'}
            or any(m.get('withdrawn') or _business_date(m) != _business_date(message) for m in (src, ack))
            or order.get('status') != 'matched' or _is_focus_closed(state, order)
            or ticket.get('our_direction') not in ('bid', 'ofr') or f.get('our_direction') != ticket['our_direction']
            or f.get('our_direction_source') == 'default_bid' or _ticket_product_conflict(f, ticket)
            or _norm_bond_name_key(f.get('bond_name')) != _norm_bond_name_key(ticket['bond_name'])
            or any(f.get(prefix + k) is not None for prefix in ('', 'counter_', 'bid_', 'ofr_')
                   for k in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
        return None
    raw = norm_spot_text(src.get('raw_text') or '')
    if not (ticket['bond_name'] in raw or str(ticket['bond_code']).split('.')[0] in raw):
        return None
    speaker = src if src['message_direction'] == message.get('message_direction') else ack
    if (speaker.get('sender_id') and message.get('sender_id')
            and str(speaker['sender_id']) != str(message['sender_id'])):
        return None
    return order


def _ticket_product_conflict(fields: dict, ticket: dict) -> bool:
    return any(
        fields.get(key) and ticket.get(key) and _product_key(fields[key]) != _product_key(ticket[key])
        for key in ('our_account_raw', 'counterparty_account_raw')
    )


def _new_inquiry_since_deal(state: dict, deal: dict, ticket: dict) -> bool:
    """明确重新询价后即使再次成交的四要素相同，也不按无号回单吞掉新一笔。
    - 对已确认（含 broker_ticket）成交：只排除 cancelled / expired 询价，后续「继续要→done」建出的已匹配续询价仍隔离旧笔；
    - 对尚待确认（oral_done）成交：忽略已 matched / deal_locked 询价，避免同一会话后一笔口头单阻断前一笔按机构核销。"""
    seen = state.get('seen_message_ids') or []
    old = deal.get('source_message_id')
    later = set(seen[seen.index(old) + 1:]) if old in seen else set(seen)
    already_broker_confirmed = any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(deal))
    excluded_statuses = ('cancelled', 'expired') if already_broker_confirmed else ('cancelled', 'expired', 'matched', 'deal_locked')
    for inq in state.get('inquiries') or []:
        if (inq.get('inquiry_id') == deal.get('inquiry_id')
                or inq.get('status') in excluded_statuses
                or inq.get('created_message_id') not in later
                or not _deal_bond_same(inq['fields'], ticket)):
            continue
        source = state.get('sources', {}).get(inq['created_message_id']) or {}
        speech = norm_spot_text(source.get('raw_text') or '')
        if (_NEW_INQUIRY_VOLUME_RE.search(speech) or _NEW_TRADE_RE.search(speech)
                or re.fullmatch(r'(?:来|拿|继续出|继续要)[吧啊哈哦\s]*', speech)):
            return True
    return False


def _independent_ticket(state, ticket, message):
    """另开指令可在单据前单独发。不能因为那句尚未建询价就反向确认前一笔。"""
    if message.get('target_quote_id') or _build_reference_context(state, message).get('has_reference'):
        return False
    # W05: 带非空约定号且与当日已存活跃成交四要素完全一致、无产品冲突时，视为同笔重复回单而非独立另开
    ag_no = ticket.get('agreement_no')
    if ag_no:
        for d in _live_deals(state):
            if (
                _deal_on_message_day(state, d, message)
                and d['fields'].get('agreement_no') == ag_no
                and _ticket_identity_matches(d['fields'], ticket)
                and _num_close(d['fields'].get('volume_wan'), ticket.get('volume_wan'))
                and not _ticket_product_conflict(d['fields'], ticket)
            ):
                return False
    identity = _bond_identity_keys(ticket.get('bond_code'), ticket.get('bond_name'))

    def directed_here(line, *, inquiry=False):
        if not (_NEW_TRADE_RE.search(line) or (inquiry and _NEW_INQUIRY_VOLUME_RE.search(line))):
            return False
        if (_AMEND_REFUSAL.search(line) or ACK_CTX_NEGATION_RE.search(line)
                or CONDITIONAL_RE.search(line) or QUESTION_MARKER_RE.search(line)):
            return False
        # 同一消息可能既发另一只券的新询价，又确认本券。只在指令所在行找它点名的券。
        keys = _mentioned_bond_keys(state, line)
        return not keys or bool(keys & identity)

    raw = _ack_core(message.get('raw_text') or '')
    if any(directed_here(line) for line in raw.splitlines()):
        return True
    seen = state.get('seen_message_ids') or []
    if len(seen) < 2:
        return False
    mid = seen[-2]
    prev = state['sources'].get(mid) or {}
    text = _ack_core(prev.get('raw_text') or '')
    if (prev.get('withdrawn') or prev.get('has_reference') or _business_date(prev) != _business_date(message)
            or not any(directed_here(line, inquiry=True) for line in text.splitlines())):
        return False
    linked = state.get('message_quote_links', {}).get(mid, ())
    if any(d.get('deal_id') in linked for d in state.get('deals', ())):
        return False
    keys = _source_bond_keys(state, mid, prev)
    return not keys or bool(keys & identity)


def _different_trade_sender(state, deal, message):
    previous = state['sources'].get(deal.get('source_message_id')) or {}
    return bool(previous.get('sender_id') and message.get('sender_id')
                and previous.get('message_direction') == message.get('message_direction')
                and previous['sender_id'] != message['sender_id'])


def _same_trade_target(state: dict, ticket: dict, message: dict, *, separate_legs=False,
                       supplement=False, reserved=()) -> tuple[dict | None, str | None]:
    """同日同会话按约定号缩小范围，再核券、价、方向和数量。普通回单不授权改量。"""
    if ticket.get('confirmation_stage') not in (*_CHAIN_BROKER_STAGES, *_CHAIN_ROBOT_STAGES, 'summary_ticket'):
        return None, None
    if message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']:
        return None, None
    number = ticket.get('agreement_no')
    used = (state.get('message_quote_links') or {}).get(message.get('message_id'), ())
    day = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
    numbered = [d for d in day if number and d['fields'].get('agreement_no') == number]
    candidates = []
    for d in numbered or day:
        if d['deal_id'] in reserved and not (supplement and d['deal_id'] in used):
            continue
        if d.get('status') == 'matched' and _different_trade_sender(state, d, message):
            continue
        f = d['fields']
        if (_agreement_conflict(f, ticket) or not _ticket_identity_matches(f, ticket)
                or not _amendment_name_matches(f, ticket)
                or not _num_close(f.get('volume_wan'), ticket.get('volume_wan'))):
            continue
        if not numbered and (
            not ticket.get('our_direction') or not f.get('our_direction')
            or _new_inquiry_since_deal(state, d, ticket)
        ):
            continue
        if separate_legs and d.get('confirmation_stage') == 'broker_ticket':
            # 同一消息的每张完整单据独立判读。相同量价不能覆盖其他对手、产品或独立分笔。
            if _opposite_institution_conflict(f, ticket, message):
                continue
            if supplement and d['deal_id'] in used:
                # 两张完整回单之间的明确补要素提示，允许补原单产品。交易主体仍须一致。
                candidates.append(d)
                continue
            if d['deal_id'] in used:
                # 项号只在原消息内标识独立行。跨消息复核时允许重新编号、重排和同笔改户。
                if (d.get('source_message_id') != message.get('message_id')
                        or _ticket_product_conflict(f, ticket)
                        or not (number and number == f.get('agreement_no'))
                        or (ticket.get('leg_no') is not None and f.get('leg_no') is not None
                            and ticket['leg_no'] != f['leg_no'])):
                    continue
        candidates.append(d)
    if candidates and not numbered and all(
            _opposite_institution_conflict(d['fields'], ticket, message) for d in candidates):
        # 不同的明确交易主体没有同笔依据。保留独立完整分单供核对，不能覆盖原机构或核销原询价。
        return None, 'DEAL_COUNTERPARTY_CONFLICT'
    if separate_legs and len(candidates) > 1:
        same_product = [d for d in candidates if not _ticket_product_conflict(d['fields'], ticket)]
        candidates = same_product or candidates
    if len(candidates) > 1:
        # 无编号的相同档位整批重发，逐张消耗同一原消息内的未用目标，不重复核量。
        if separate_legs:
            evidence = ticket.get('evidence_text') or ''
            same = [d for d in candidates if evidence and d.get('evidence_text') == evidence[:200]
                    and d.get('confirmation_stage') == 'broker_ticket']
            if same and len({d.get('source_message_id') for d in same}) == 1:
                return same[0], None
        # 多笔四要素相同时，优先推进待确认的口头/未闭环成交，不让已确认成交上的绑定机构吞掉新一笔。
        stage = ticket.get('confirmation_stage')
        pending = [
            d for d in candidates
            if not _opposite_institution_conflict(d['fields'], ticket, message)
            and (
                (stage in _CHAIN_BROKER_STAGES and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d)))
                or (stage in _CHAIN_ROBOT_STAGES and stage not in [c.get('stage') for c in _deal_chain(d)]
                    and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in _deal_chain(d)))
            )
        ]
        if len(pending) == 1:
            target = pending[0]
            if not ticket.get('our_direction') and target['fields'].get('our_direction'):
                ticket['our_direction'] = target['fields']['our_direction']
                _map_ticket_parties(ticket, extract_identity_profile(message, state))
            return target, None
        if len(pending) > 1:
            candidates = pending
        identified = [
            d for d in candidates if _bound_institution(d['fields'], message) and _ticket_institution(ticket)
            and not _opposite_institution_conflict(d['fields'], ticket, message)
        ]
        if len(identified) == 1:
            return identified[0], None
        return None, 'DEAL_AMEND_TARGET_CONFLICT'
    if not candidates:
        return None, 'DEAL_AGREEMENT_REUSED' if numbered else None
    target = candidates[0]
    if not ticket.get('our_direction') and target['fields'].get('our_direction'):
        ticket['our_direction'] = target['fields']['our_direction']
        _map_ticket_parties(ticket, extract_identity_profile(message, state))
    return target, None


def _same_own_product_number(fields: dict, ticket: dict) -> bool:
    """只比较本方产品末尾的完整期号，不能按数字子串或对手产品归并。"""
    a = fields.get('counterparty_account_raw')
    b = ticket.get('counterparty_account_raw')
    if a and b and _norm_compare_text(a) != _norm_compare_text(b):
        return False
    if len(fields.get('account_allocations') or []) > 1:
        return False
    def number(item):
        name = _norm_compare_text(item.get('our_account_raw'))
        match = re.search(r'(\d+|[零〇一二三四五六七八九十百千]+)号[)】]?\Z', name)
        return match[1] if match else None
    old = number(fields)
    return bool(old and old == number(ticket))


def _ticket_terms_match(state: dict, deal: dict, ticket: dict, message: dict, *,
                        compare_products=True, compare_settlement=True, compare_volume=True) -> bool:
    """确认与撤回共用同一组明示条件。缺失字段可以补全，冲突字段不能互相覆盖。"""
    fields = deal['fields']
    if (_agreement_conflict(fields, ticket) or not _ticket_identity_matches(fields, ticket)
            or compare_volume and not _num_close(fields.get('volume_wan'), ticket.get('volume_wan'))):
        return False
    # 兼容没有显式来源标记的老口头成交。姓名可补，已给定的交易机构不可覆盖。
    if ('counterparty_from_session' not in fields and deal.get('confirmation_stage') == 'oral_done'
            and _norm_cp_name(fields.get('counterparty_name')) == _norm_cp_name(message.get('counterparty_name'))):
        fields = dict(fields, counterparty_from_session=True)
    if _opposite_institution_conflict(fields, ticket, message):
        return False
    if compare_products and _ticket_product_conflict(fields, ticket):
        return False
    return not compare_settlement or not _settlement_conflict(
        _norm_settlement_key(fields.get('settlement_raw') or fields.get('clearing_time'), _deal_message_time(state, deal)),
        _norm_settlement_key(ticket.get('settlement_raw') or ticket.get('clearing_time'), message.get('message_time')),
    )


def _withdraw_matched_before_cancel(state, orders, mid, deal_results):
    """按选定询价撤销其关联的待确认记录。"""
    ids = {q['inquiry_id'] for q in orders}
    linked = [d for d in state.get('deals', ()) if d.get('inquiry_id') in ids and d.get('status') == 'matched']
    for deal in linked:
        _withdraw_deal(state, deal, mid, None)
        if deal_results is not None and deal['status'] == 'withdrawn':
            deal_results.append(copy.deepcopy(deal))
    return True


def _withdraw_deal(state: dict, deal: dict, mid: str, targets: list[str] | None) -> None:
    """只撤当前成交编号，不能重新激活原询价或其他同券报价。"""
    if deal.get('status') in ('withdrawn', 'cancelled'):
        return
    deal.update(status='withdrawn', withdrawn_message_id=mid, updated_message_id=mid,
                counts_as_deal=False, version=int(deal.get('version') or 1) + 1)
    if state.get('pending_deal_amend_id') == deal['deal_id']:
        state.pop('pending_deal_amend_id')
    _link_message_entity(state, mid, deal['deal_id'])
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if not inq:
        return
    _sync_closed_size(inq, deal, mid)
    if not _deal_on_message_day(state, deal, (state.get('sources') or {}).get(mid) or {}):
        inq['status'] = 'expired'
    if not _inquiry_has_deal(state, inq):
        # 撤销不重新打开旧询价。
        inq['last_trade_withdrawn'] = mid
        inq.pop('pending_partial',None)
    if targets is not None and inq.get('updated_message_id') != mid:
        targets.append(inq['inquiry_id'])
        _link_message_entity(state, mid, inq['inquiry_id'])
        inq['updated_message_id'] = mid
        inq['version'] += 1


def _first_sized_confirmation(state, ticket, message, *, reserved=(), separate_legs=False):
    """原口头单根本没报量时，仅按唯一在账的同券同向同价目标补首次正式数量。"""
    if (ticket.get('confirmation_stage') not in _CHAIN_BROKER_STAGES
            or not ticket.get('volume_wan') or not ticket.get('buyer_raw') or not ticket.get('seller_raw')
            or ticket.get('our_direction') not in ('bid', 'ofr') or ticket.get('amend_only')
            or message.get('conversation_type') == 'group'):
        return None
    ref = _build_reference_context(state, message)
    refs = _lot_reference_ids(message, ref)
    if ref.get('diverged') or (ref.get('has_reference') and not refs):
        return None
    candidates = []
    for deal in _live_deals(state):
        old = deal['fields']
        if (deal['deal_id'] in reserved or deal.get('status') != 'matched'
                or deal.get('confirmation_stage') != 'oral_done' or old.get('volume_wan') is not None
                or _different_trade_sender(state, deal, message)
                or deal.get('credited_volume_wan') or old.get('our_direction') != ticket['our_direction']
                or not _deal_on_message_day(state, deal, message)
                or (refs and deal.get('inquiry_id') not in refs)
                or (separate_legs and not (old.get('agreement_no') and old['agreement_no'] == ticket.get('agreement_no')))):
            continue
        inq = _inquiry_by_id(state, deal.get('inquiry_id'))
        if (not inq or inq.get('status') != 'matched' or not inq.get('deal_locked')
                or not _ticket_party_fits_inquiry(inq, ticket, message)
                or not _amendment_name_matches(old, ticket)
                or _new_inquiry_since_deal(state, deal, ticket)):
            continue
        # 仅在临时副本中补上唯一缺失的量，其余价格、机构、产品、清算和约定号全部按原规则核对。
        filled = dict(deal, fields=dict(old, volume_wan=ticket['volume_wan']))
        if _ticket_terms_match(state, filled, ticket, message):
            candidates.append(deal)
    numbered = [d for d in candidates if ticket.get('agreement_no') and d['fields'].get('agreement_no') == ticket['agreement_no']]
    choices = numbered or candidates
    return choices[0] if len(choices) == 1 else None


def _confirm_chain_target(state: dict, deal_dict: dict, message: dict | None = None,
                          *, target: dict | None = None, product_conflicts=None,
                          allow_same_number: bool | None = None) -> dict | None:
    """只负责推进确认阶段。已经定位的同笔回单若仅改户、改清算，走要素修改分支。"""
    stage = deal_dict.get('confirmation_stage')
    if stage not in _CHAIN_ROBOT_STAGES + _CHAIN_BROKER_STAGES:
        return None
    v = deal_dict.get('volume_wan')
    if v is None or not any(deal_dict.get(k) is not None for k in ('yield_pct', 'net_price', 'full_price')):
        return None
    refs = _lot_reference_ids(message, _build_reference_context(state, message)) if message and target is None else set()
    matching_number = []
    can_match_number = (target is None) if allow_same_number is None else allow_same_number
    for deal in ([target] if target is not None else reversed(_live_deals(state))):
        if message and not _deal_on_message_day(state, deal, message) and _reply_targets_deal(state, message) is not deal:
            continue
        if refs and not _lot_is_referenced(deal, refs):
            continue
        # 先核对锁定项与产品。清算同时变化不能让冲突单绕过下方产品门槛。
        product_conflict = _ticket_product_conflict(deal['fields'], deal_dict)
        if not deal_dict.get('our_direction') or not _ticket_terms_match(
                state, deal, deal_dict, message or {}, compare_products=False, compare_settlement=not product_conflict):
            continue
        if target is None and not refs and (_new_inquiry_since_deal(state, deal, deal_dict)
                or (message and deal.get('status') == 'matched' and _different_trade_sender(state, deal, message))):
            continue
        stages = [c.get('stage') for c in _deal_chain(deal)]
        if target is not None and (stage in stages or any(s in _CHAIN_BROKER_STAGES for s in stages)):
            continue
        if stage in _CHAIN_BROKER_STAGES and any(s in _CHAIN_BROKER_STAGES for s in stages):
            continue
        if product_conflict:
            # 首张中介确认给出的本方产品全称优先。只有完整条件已匹配且有口头成交时才按尾号确认。
            if (can_match_number and stage == 'broker_ticket' and 'oral_done' in stages
                    and 'summary_ticket' not in stages and _same_own_product_number(deal['fields'], deal_dict)):
                matching_number.append(deal)
            if product_conflicts is not None:
                product_conflicts.append(deal)
            continue
        return deal
    # 完整产品名匹配优先。两个待确认编号都只有相同尾号时不能任意取最近一笔。
    return matching_number[0] if len(matching_number) == 1 else None


def _credit_ticket_inquiry(state, deal, stage, had_fill, mid, target_ids):
    """普通回单与带更正的回单共用一次核量。明确引用的往日成交只更新历史余额。"""
    inq = _restore_booked_inquiry(state, deal.get('inquiry_id'))
    if not inq:
        return
    f, terms = inq['fields'], deal['fields']
    formal = stage in _CHAIN_BROKER_STAGES or had_fill
    size = terms.get('volume_wan')
    if formal and size and not had_fill:
        deal['credited_volume_wan'] = size
        deal.pop('reserved_volume_wan', None)
    inq['closed_deal_id'] = deal['deal_id']
    _close_inquiry_amount(inq, size, formal=formal, stated=bool(deal.get('credited_volume_wan')))
    inq.pop('has_pending_ask', None)
    if terms.get('counterparty_name'):
        f['counterparty_institution_raw'] = terms['counterparty_name']
        f['counterparty_institution_from_session'] = bool(terms.get('counterparty_from_session'))
    if inq.get('updated_message_id') != mid:
        inq['version'] += 1
    inq['updated_message_id'] = mid
    if mid not in inq.setdefault('source_message_ids', []):
        inq['source_message_ids'].append(mid)
    target_ids.append(inq['inquiry_id'])
    _link_message_entity(state, mid, inq['inquiry_id'])


def _absorb_confirmation_ticket(
    state: dict,
    deal: dict,
    deal_dict: dict,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
    amendment_results: list[dict],
    product_evidence: dict,
) -> None:
    """把确认单并入已有成交。已有量不覆盖，仅对缺量口头单补首张正式回单的量。"""
    mid = message['message_id']
    stage = deal_dict.get('confirmation_stage')
    chain = list(_deal_chain(deal))
    had_fill = any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in chain)
    chain.append({'stage': stage, 'message_id': mid})
    deal['confirmation_chain'] = chain
    f = deal.setdefault('fields', {})
    before = copy.deepcopy(f)
    initial_volume = f.get('volume_wan') is None and deal_dict.get('volume_wan') is not None
    if initial_volume:
        deal['credited_volume_wan'] = 0.0
        f['volume_wan'] = deal_dict['volume_wan']
        state.setdefault('_deal_amend_allow', []).append(deal['deal_id'])
    if deal_dict.get('volume_parts_wan') and _num_close(f.get('volume_wan'), deal_dict.get('volume_wan')):
        _set_size_parts(f, deal_dict['volume_parts_wan'])
    if product_evidence:
        deal.setdefault('product_evidence', {}).update(product_evidence)
    price_added = _supplement_ticket_prices(f, deal_dict)
    if (deal_dict.get('our_account_raw') and f.get('our_account_raw') != deal_dict['our_account_raw']
            and len(f.get('account_allocations') or []) == 1):
        f['account_allocations'] = [{**f['account_allocations'][0], 'account': deal_dict['our_account_raw']}]
        f['account_allocation_message_id'] = mid
        state.setdefault('_deal_supplement_allow', []).append(deal['deal_id'])
    for k in ('agreement_no', 'counterparty_name', 'seller_raw', 'buyer_raw', 'our_account_raw', 'counterparty_account_raw',
              'tenor_raw', 'broker_raw', 'leg_no'):
        if deal_dict.get(k):
            f[k] = deal_dict[k]
    if deal_dict.get('counterparty_name'):
        f['counterparty_from_session'] = False

    for k in ('bond_code', 'market'):
        if deal_dict.get(k) and not f.get(k):
            f[k] = deal_dict[k]
    clearing = deal_dict.get('settlement_raw') or deal_dict.get('clearing_time')
    if clearing:
        f['settlement_raw'] = clearing
        f['clearing_time'] = clearing
        enrich_delivery_date_fields(f, message.get('message_time'))
    ex_f = deal_dict.get('exercise_flag')
    if ex_f:
        f['exercise_flag'] = ex_f
        f['exercise_type'] = ex_f
        f['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    f['confirmation_stage'] = stage
    deal['confirmation_stage'] = stage
    deal['status'] = 'confirmed'
    deal['version'] = int(deal.get('version') or 1) + 1
    deal['updated_message_id'] = mid
    state.setdefault('_deal_confirm_allow', []).append(deal.get('deal_id'))
    # 单纯进入下一确认阶段（包括等价清算日期的重述）不生成改成交事件。
    if initial_volume or price_added or any(before.get(k) != f.get(k) and f.get(k) for k in ('our_account_raw', 'counterparty_account_raw')):
        _record_amendment(
            state, amendment_results, target_type='deal', entity=deal, before_fields=before, after_fields=f,
            attribution_level='L1_EXPLICIT_BOND', raw_tokens={}, message_id=mid,
        )

    _credit_ticket_inquiry(state, deal, stage, had_fill, mid, target_inquiry_ids)
    if _deal_on_message_day(state, deal, message):
        _set_focus(state, None)
        state['last_closed_inquiry_id'] = deal.get('inquiry_id') or state.get('last_closed_inquiry_id')
        state['last_closed_deal_id'] = deal.get('deal_id')
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        state['last_closed_stage'] = stage
    deal_results.append(copy.deepcopy(deal))
    current_items.append(copy.deepcopy(deal))
    _link_message_entity(state, mid, deal['deal_id'])
    tag = 'MATCH_CONFIRM' if stage in _CHAIN_ROBOT_STAGES else 'DEAL_REPORT'
    if tag not in intents:
        intents.append(tag)
    attribution_records.append((
        'L1_EXPLICIT_BOND',
        (f"成交 {deal['deal_id']} 由首张正式回单补齐数量，沿用原编号" if initial_volume
         else f"确认链：{stage} 与成交 {deal['deal_id']} 的债券、方向、价格、量一致，确认同一笔成交，不新开成交编号"),
    ))


def _summary_receipts(state, ticket, message):
    """汇总行只能核对同日同批、同券同向同价的完整分笔集合，不能跨消息凑量。"""
    if (not ticket.get('our_direction') or not ticket.get('volume_wan')
            or message.get('target_quote_id') or _build_reference_context(state, message)['has_reference']):
        return []
    groups = {}
    for deal in _live_deals(state):
        fields = deal['fields']
        if (deal.get('confirmation_stage') != 'broker_ticket' or not _deal_on_message_day(state, deal, message)
                or not fields.get('volume_wan') or not _ticket_identity_matches(fields, ticket)
                or not _amendment_name_matches(fields, ticket)):
            continue
        source = _deal_chain(deal)[-1].get('message_id') or deal.get('source_message_id')
        if source:
            groups.setdefault(source, []).append(deal)
    if len(groups) == 1:
        group = next(iter(groups.values()))
        if len(group) > 1 and sum(Decimal(str(d['fields']['volume_wan'])) for d in group) == Decimal(str(ticket['volume_wan'])):
            return group
    return []


def _ticket_groups_at_start(state, message, legs, *, supplement_rows=()):
    """同条回单逐腿对照入轮时的询价，不让先到的腿决定后到的腿是否能匹配。"""
    if len(legs) < 2 or message.get('conversation_type') == 'group':
        return []
    ref = _build_reference_context(state, message)
    refs = _lot_reference_ids(message, ref)
    if ref.get('diverged') or (ref.get('has_reference') and not refs):
        return []
    provisional = {}
    active = []
    for order in state['inquiries']:
        if (not _inquiry_on_message_day(state, order, message) or order.get('source_withdrawn')
                or order.get('status') not in ('inquiring', 'negotiating', 'matched')
                or order['fields'].get('our_direction_source') == 'default_bid'
                or refs and not _lot_is_referenced(order, refs)):
            continue
        if _is_focus_closed(state, order):
            # 唯一例外是未报明量的口头总单。正式单必须在这一条消息中完整说明它。
            old = _deal_for_inquiry(state, order)
            if (not old or old.get('status') != 'matched' or old.get('confirmation_stage') != 'oral_done'
                    or not old.get('reserved_volume_wan') or old.get('credited_volume_wan')
                    or old.get('volume_revision_message_id') or not _deal_on_message_day(state, old, message)
                    or _different_trade_sender(state, old, message)):
                continue
            provisional[order['inquiry_id']] = old
        active.append(order)
    groups = {}
    for n, leg in legs.items():
        if n in supplement_rows:
            continue
        if _same_trade_target(state, leg, message)[0] is not None:
            continue
        side = leg.get('our_direction')
        if side not in ('bid','ofr') or not _valid_trade_size(leg.get('volume_wan')):
            continue
        prices = tuple(leg.get(key) for key in _OFFER_PRICE_KEYS)
        if not any(p is not None for p in prices):
            continue
        matches = [o for o in active if o['fields'].get('our_direction') == side
                   and _deal_bond_same(o['fields'], leg, complete_inquiry=True)
                   and _ticket_inquiry_price_matches(o['fields'], prices)
                   and _ticket_party_fits_inquiry(o, leg, message)]
        if len(matches) == 1:
            order = matches[0]
            groups.setdefault(order['inquiry_id'], (order, []))[1].append(n)
    result = []
    for iid, (order, indexes) in groups.items():
        deduped = []
        for n in indexes:
            leg_n = legs[n]
            if any(
                legs[m].get('agreement_no') and legs[m].get('agreement_no') == leg_n.get('agreement_no')
                and _num_close(legs[m].get('volume_wan'), leg_n.get('volume_wan'))
                and not _opposite_institution_conflict(legs[m], leg_n, message)
                and not _ticket_product_conflict(legs[m], leg_n)
                for m in deduped
            ):
                continue
            deduped.append(n)
        indexes = deduped
        if len(indexes) < 2:
            continue
        first = legs[indexes[0]]
        if not all(_ticket_identity_matches(first, legs[n]) for n in indexes):
            continue
        total = float(sum(Decimal(str(legs[n]['volume_wan'])) for n in indexes))
        original = provisional.get(iid)
        if original:
            f = original['fields']
            if (not _num_close(total, f.get('volume_wan')) or f.get('agreement_no')
                    or any(legs[n].get('agreement_no') or not _ticket_terms_match(
                        state, original, legs[n], message, compare_volume=False) for n in indexes)):
                continue
        result.append((order, indexes, total, original, _proposal_snapshot(order['fields'])))
    return result


def _confirm_ticket_groups(state, message, groups, created, targets):
    """同一条消息内合计仅用于展示和辨认口头总单。每张单有独立编号，之后各改各的。"""
    mid = message['message_id']
    for order, indexes, total, original, snapshot in groups:
        rows = [created.get(n) for n in indexes]
        iid = order['inquiry_id']
        valid_rows = [
            d for d in rows
            if d and d.get('source_message_id') == mid and d.get('inquiry_id') in (None, iid)
            and d.get('confirmation_stage') == 'broker_ticket'
        ]
        seen_ids = set()
        unique_deals = []
        for d in valid_rows:
            did = d['deal_id']
            if did not in seen_ids:
                seen_ids.add(did)
                unique_deals.append(d)
        if len(valid_rows) != len(rows) or len(unique_deals) != len(rows):
            order_open_for_group = bool(
                order
                and order.get('status') not in ('filled', 'partial_filled', 'cancelled', 'expired')
                and not order.get('deal_locked')
                and not any(
                    d.get('inquiry_id') == iid
                    and d.get('status') in ('confirmed', 'matched')
                    and d.get('deal_id') not in seen_ids
                    for d in state.get('deals', [])
                )
            )
            if (not original and len(unique_deals) >= 1 and order_open_for_group
                    and all(d.get('inquiry_id') in (None, iid) for d in unique_deals)
                    and all(d is None or d in unique_deals for d in rows)):
                for d in unique_deals:
                    d.update(
                        inquiry_id=iid,
                        credited_volume_wan=d['fields']['volume_wan'],
                        proposal_before_confirmation=d.get('proposal_before_confirmation') or snapshot,
                    )
                sole = unique_deals[0]
                sf = sole['fields']
                of = order['fields']
                clean_code = split_code_market(sf['bond_code'])[0] if sf.get('bond_code') else None
                if clean_code and not of.get('bond_code'):
                    of['bond_code'] = clean_code
                    if sf.get('bond_name'):
                        of['bond_name'] = sf['bond_name']
                if clean_code and not of.get('market'):
                    of['market'] = sf.get('market') or split_code_market(sf['bond_code'])[1]
                if sf.get('broker_raw') and not of.get('broker_raw'):
                    of['broker_raw'] = sf['broker_raw']
                if sf.get('counterparty_name') and not sf.get('counterparty_from_session'):
                    of['counterparty_institution_raw'] = sf['counterparty_name']
                    of['counterparty_institution_from_session'] = False
                if len(unique_deals) == 1:
                    order['closed_deal_id'] = sole['deal_id']
                    closed_qty = sf['volume_wan']
                else:
                    order.pop('closed_deal_id', None)
                    order['closed_deal_ids'] = [d['deal_id'] for d in unique_deals]
                    closed_qty = float(sum(Decimal(str(d['fields']['volume_wan'])) for d in unique_deals))
                _close_inquiry_amount(order, closed_qty, formal=True, stated=True)
                order.pop('has_pending_ask', None)
                if order.get('updated_message_id') != mid:
                    order['version'] += 1
                    order['updated_message_id'] = mid
                    if mid not in order['source_message_ids']:
                        order['source_message_ids'].append(mid)
                if iid not in targets:
                    targets.append(iid)
                _link_message_entity(state, mid, iid)
                state['last_closed_deal_id'] = sole['deal_id'] if len(unique_deals) == 1 else None
                state['last_closed_inquiry_id'] = iid
                state['last_closed_turn_seq'] = state['turn_seq']
                state['last_closed_stage'] = 'broker_ticket'
                _set_focus(state, None)
            continue
        ids = [d['deal_id'] for d in rows]
        if original:
            original.update(status='allocated', counts_as_deal=False, allocated_to_deal_ids=ids,
                            version=original.get('version', 1)+1, updated_message_id=mid)
            original.pop('reserved_volume_wan', None)
            state.setdefault('_deal_confirm_allow', []).append(original['deal_id'])
        for d in rows:
            d.update(inquiry_id=iid, credited_volume_wan=d['fields']['volume_wan'],
                     proposal_before_confirmation=snapshot)
            if original:
                d['provisional_deal_id'] = original['deal_id']
        order.pop('closed_deal_id', None)
        order['closed_deal_ids'] = ids
        _close_inquiry_amount(order, total, formal=True, stated=True)
        order.pop('has_pending_ask', None)
        if order.get('updated_message_id') != mid:
            order['version'] += 1
            order['updated_message_id'] = mid
            order['source_message_ids'].append(mid)
        if iid not in targets:
            targets.append(iid)
        _link_message_entity(state, mid, iid)
        # 整组没有一个可以由无指向应答选取的末笔。
        state['last_closed_deal_id'] = None
        state['last_closed_inquiry_id'] = iid
        state['last_closed_turn_seq'] = state['turn_seq']
        state['last_closed_stage'] = 'broker_ticket'
        _set_focus(state, None)


def _ingest_deal_ticket(
    state: dict,
    deal_dict: dict,
    message: dict,
    deal_results: list[dict],
    current_items: list[dict],
    intents: list[str],
    target_inquiry_ids: list[str],
    attribution_records: list[tuple[str, str]],
    amendment_results: list[dict],
    issues: list[dict],
    *, ticket_start=0, ticket_end=None, separate_legs=False, supplement=False, reserved=(), group_order=None,
) -> None:
    """先识别同笔回执。独立新单只关联同券、同方向、同价的在谈目标。"""
    mid = message['message_id']
    profile = extract_identity_profile(message, state)
    if deal_dict.get('direction_conflict'):
        # 身份冲突不允许按焦点或历史价量补方向，也不能把未核实的一笔计入询价。
        issues.append({'message_id': mid, 'code': 'DEAL_DIRECTION_UNRESOLVED', 'source': 'deal_terms',
                       'reason': '单据的机构和联系人归属冲突，未绑定询价或核销成交量'})
        attribution_records.append(('UNRESOLVED', '本方买卖方向证据冲突'))
        return
    _map_ticket_parties(deal_dict, profile)
    volume = deal_dict.get('volume_wan')
    if volume is not None and volume <= 0:
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    if deal_dict.get('confirmation_stage') == 'summary_ticket':
        covered = _summary_receipts(state, deal_dict, message)
        if covered:
            for original in covered:
                did = original['deal_id']
                _link_message_entity(state, mid, did)
                state['sources'][mid].setdefault('receipt_ids', {})[did] = original['fields'].get('leg_no')
            if 'ACK' not in intents:
                intents.append('ACK')
            attribution_records.append(('L1_EXPLICIT_BOND', f'汇总量与同一批 {len(covered)} 张成交回执合计相符，不再核量'))
            return
    amend_target, conflict = _ticket_amend_target(
        state, message, deal_dict, separate_legs=separate_legs, reserved=reserved,
    )
    explicit = amend_target is not None
    receipt_issue = None
    independent = not explicit and not conflict and _independent_ticket(state, deal_dict, message)
    if independent:
        number = deal_dict.get('agreement_no')
        if number and any(d['fields'].get('agreement_no') == number and _deal_on_message_day(state, d, message)
                          for d in _live_deals(state)):
            receipt_issue = 'DEAL_AGREEMENT_REUSED'
    elif not amend_target and not conflict:
        if separate_legs and _reply_deals(state, message):
            # 仅为本行解除属于另一张回单的引用，保留新单自己的当日询价匹配和约定号检查。
            message = {k: v for k, v in message.items() if k not in (
                'reply_to_message_id', 'reply_reference', 'reply_snapshot', 'reply_context', 'target_quote_id'
            )}
        amend_target, receipt_issue = _same_trade_target(
            state, deal_dict, message, separate_legs=separate_legs, supplement=supplement, reserved=reserved,
        )
        conflict = receipt_issue == 'DEAL_AMEND_TARGET_CONFLICT'
    product_evidence = _deal_products(
        message, deal_dict, amend_target, issues, start=ticket_start, end=ticket_end,
    ) if deal_dict.get('our_direction') in ('bid', 'ofr') else {}
    if amend_target is not None:
        original = amend_target['fields']
        if _opposite_institution_conflict(original, deal_dict, message):
            issues.append({'message_id': mid, 'code': 'DEAL_COUNTERPARTY_CONFLICT',
                           'target_ref': amend_target['deal_id'], 'source': 'deal_terms',
                           'reason': '交易对手机构与原成交冲突，保留原成交待核'})
            attribution_records.append(('UNRESOLVED', '同一成交不能变更会话交易机构'))
            return
        if (len(original.get('account_allocations') or []) > 1 and deal_dict.get('our_account_raw')
                and original.get('our_account_raw') != deal_dict['our_account_raw']):
            conflict = True
        if (len(original.get('counterparty_account_allocations') or []) > 1 and deal_dict.get('counterparty_account_raw')
                and original.get('counterparty_account_raw') != deal_dict['counterparty_account_raw']):
            conflict = True
        # 只补户名时保留机构。后续的占位和缺项均不能清掉已有的产品。
        if _ticket_institution(original) and deal_dict.get('counterparty_name'):
            deal_dict['counterparty_name'] = original['counterparty_name']
        if original.get('our_direction') in ('bid', 'ofr'):
            for side, key in (('bid', 'buyer_raw'), ('ofr', 'seller_raw')):
                account = 'our_account_raw' if original['our_direction'] == side else 'counterparty_account_raw'
                if (original.get(account) and not deal_dict.get(account)
                        or deal_dict.get(key) in ('【】', '待定', '待补') and original.get(key)):
                    deal_dict.pop(key, None)
    if conflict:
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        attribution_records.append(('UNRESOLVED', '改成交的目标不唯一或券价方向冲突，保留原成交'))
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return
    if not deal_dict.get('our_direction') and deal_dict.get('buyer_raw') and deal_dict.get('seller_raw'):
        # 双方名称都是未登记产品时，可由唯一匹配的口头成交或机器人确认单提供本方方向。
        prior = [amend_target] if amend_target else [
            d for d in _live_deals(state)
            if d.get('confirmation_stage') in ('oral_done', *_CHAIN_ROBOT_STAGES)
            and _deal_on_message_day(state, d, message)
            and _ticket_terms_match(state, d, deal_dict, message)
        ]
        if len(prior) == 1 and prior[0]['fields'].get('our_direction') in ('bid', 'ofr'):
            side = prior[0]['fields']['our_direction']
            projected = dict(deal_dict, our_direction=side)
            _map_ticket_parties(projected, profile)
            if amend_target or _ticket_terms_match(state, prior[0], projected, message):
                deal_dict = projected
                product_evidence = _deal_products(
                    message, deal_dict, prior[0], issues, start=ticket_start, end=ticket_end,
                )
    # 引用只限缩候选。未改要素的首张确认单仍须补齐确认链和已成交量。
    product_conflicts = []
    chain_target = None if receipt_issue or independent else _confirm_chain_target(
        state, deal_dict, message, target=amend_target, product_conflicts=product_conflicts,
        allow_same_number=not explicit,
    )
    if not (independent or chain_target or amend_target or product_conflicts) and receipt_issue in (None, 'DEAL_AGREEMENT_REUSED'):
        chain_target = _first_sized_confirmation(
            state, deal_dict, message, reserved=reserved, separate_legs=separate_legs,
        )
        if (chain_target and receipt_issue == 'DEAL_AGREEMENT_REUSED'
                and chain_target['fields'].get('agreement_no') != deal_dict.get('agreement_no')):
            # 约定号已被另一笔占用时，不能借首次给量把同号写到别的口头单上。
            chain_target = None
    if volume is not None and (chain_target or amend_target) and not _valid_trade_size(volume):
        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
        return
    if chain_target is not None:
        state.pop('pending_deal_amend_id', None)
        _absorb_confirmation_ticket(
            state, chain_target, deal_dict, message, deal_results, current_items, intents, target_inquiry_ids, attribution_records,
            amendment_results, product_evidence,
        )
        return
    # 未显式更正且无共同约定号的 oral_done → broker_ticket 产品名冲突时，不覆写原口头产品，转入分笔并报 DEAL_PRODUCT_CONFLICT。
    if (amend_target is not None and product_conflicts and not explicit
            and amend_target in product_conflicts
            and not (amend_target['fields'].get('agreement_no') and deal_dict.get('agreement_no'))):
        amend_target = None
    if amend_target is not None:
        ticket_stage = deal_dict.get('confirmation_stage')
        if deal_dict.get('amend_only'):
            ticket_stage = None
        stage_rank = {'oral_done': 1, 'first_confirm': 2, 'double_confirm': 2, 'robot_confirm': 2, 'broker_ticket': 3}
        cur_stage = amend_target.get('confirmation_stage') or (amend_target.get('fields') or {}).get('confirmation_stage')
        cur_chain = list(_deal_chain(amend_target))
        had_fill = any(c.get('stage') in ('broker_ticket', 'summary_ticket') for c in cur_chain)
        should_promote = bool(
            ticket_stage in (_CHAIN_ROBOT_STAGES + _CHAIN_BROKER_STAGES)
            and (
                stage_rank.get(ticket_stage, 0) > stage_rank.get(cur_stage or '', 0)
                or (ticket_stage in _CHAIN_BROKER_STAGES and not any(c.get('stage') in _CHAIN_BROKER_STAGES for c in cur_chain))
            )
        )
        changed = _apply_deal_amendment(
            state,
            amend_target,
            message,
            amendment_results,
            volume_wan=deal_dict.get('volume_wan'),
            volume_parts_wan=deal_dict.get('volume_parts_wan'),
            settlement_raw=deal_dict.get('settlement_raw'),
            exercise_flag=deal_dict.get('exercise_flag'),
            counterparty_name=deal_dict.get('counterparty_name'),
            seller_raw=deal_dict.get('seller_raw'),
            buyer_raw=deal_dict.get('buyer_raw'),
            our_account_raw=deal_dict.get('our_account_raw'),
            counterparty_account_raw=deal_dict.get('counterparty_account_raw'),
            agreement_no=deal_dict.get('agreement_no'),
            confirmation_ticket=deal_dict if ticket_stage and not should_promote else None,
            product_evidence=product_evidence,
            attribution_level='L2_REPLY_REFERENCE' if explicit else 'L1_EXPLICIT_BOND',
        )
        if not changed and not should_promote:
            if ticket_stage:
                _link_message_entity(state, mid, amend_target['deal_id'])
                if not any(i.get('code') == 'DEAL_PRODUCT_AMBIGUOUS' and i.get('target_ref') == amend_target['deal_id']
                           for i in issues):
                    _confirm_deal_revision(state, amend_target, mid, product_evidence)
                    if mid not in (amend_target.get('source_message_id'), amend_target.get('updated_message_id')):
                        # 仅记录本轮回执所确认的原成交，不作为新增、修改或核量事件。
                        state['sources'][mid].setdefault('receipt_ids', {})[amend_target['deal_id']] = deal_dict.get('leg_no')
                attribution_records.append(('L1_EXPLICIT_BOND', '相同成交回执已登记，本轮不重复核量'))
                if 'ACK' not in intents:
                    intents.append('ACK')
            return
        if should_promote:
            # RULE-P1-2：改成交同时携带更高级确认单（broker_ticket / robot_confirm）时，
            # 推进 oral_done -> confirmed/broker_ticket、追加确认链并核销询价已成交量，避免后续重复成交单被再次吸收。
            state.pop('pending_deal_amend_id', None)
            cur_chain.append({'stage': ticket_stage, 'message_id': mid})
            amend_target['confirmation_chain'] = cur_chain
            af = amend_target.setdefault('fields', {})
            _supplement_ticket_prices(af, deal_dict)
            for k in ('tenor_raw', 'broker_raw', 'leg_no'):
                if deal_dict.get(k):
                    af[k] = deal_dict[k]
            for k in ('bond_code', 'market'):
                if deal_dict.get(k) and not af.get(k):
                    af[k] = deal_dict[k]
            af['confirmation_stage'] = ticket_stage
            amend_target['confirmation_stage'] = ticket_stage
            amend_target['status'] = 'confirmed'
            if not changed:
                amend_target['version'] = int(amend_target.get('version') or 1) + 1
                amend_target['updated_message_id'] = mid
                _link_message_entity(state, mid, amend_target['deal_id'])
            state.setdefault('_deal_confirm_allow', []).append(amend_target.get('deal_id'))
            if _deal_on_message_day(state, amend_target, message):
                state['last_closed_stage'] = ticket_stage
            _credit_ticket_inquiry(state, amend_target, ticket_stage, had_fill, mid, target_inquiry_ids)
        deal_results.append(copy.deepcopy(amend_target))
        current_items.append(copy.deepcopy(amend_target))
        _link_message_entity(state, mid, amend_target['deal_id'])
        if 'DEAL_AMEND' not in intents:
            intents.append('DEAL_AMEND')
        attribution_records.append((
            'L2_REPLY_REFERENCE',
            f"沿用成交 {amend_target['deal_id']}，同步本轮修改的要素与询价核销量",
        ))
        return
    deal_id = _alloc_id(state, 'deal', 'sd')
    if receipt_issue == 'DEAL_AGREEMENT_REUSED':
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': receipt_issue, 'reason': '约定号重复，完整单据的债券、方向、价格或数量不同，已另开成交编号',
        })
    elif receipt_issue == 'DEAL_COUNTERPARTY_CONFLICT':
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': receipt_issue, 'reason': '同要素回执的交易机构不同，已独立保留，需核对会话与交易主体',
        })
    if product_conflicts:
        issues.append({
            'message_id': mid, 'code': 'DEAL_PRODUCT_CONFLICT', 'source': 'deal_terms',
            'target_ref': deal_id, 'related_deal_ids': [d['deal_id'] for d in product_conflicts],
            'reason': '与已有成交的产品名不一致，已分别保留，请核对成交编号和户名',
        })
    deal_code_clean = split_code_market(deal_dict['bond_code'])[0] if deal_dict.get('bond_code') else None
    deal_name_norm = _norm_deal_bond_name(deal_dict.get('bond_name'))

    matched_inq = None
    attr_lvl, attr_rsn = 'NEW_ENTITY', '独立成交明细接入'
    # 同笔回单已在上面合并。独立新单只能找仍在谈的询价，不能复用已成交的父单。
    same_bond = [i for i in state['inquiries'] if _inquiry_on_message_day(state, i, message)
                 and _deal_bond_same(i['fields'], deal_dict, complete_inquiry=True)]
    # 产品不一致时，新单不得核销另一户的询价量。
    excluded = {d.get('inquiry_id') for d in product_conflicts if d.get('inquiry_id')}
    for d in _live_deals(state):
        if independent or (d.get('status') == 'matched' and _different_trade_sender(state, d, message)):
            excluded.add(d.get('inquiry_id'))
    if receipt_issue == 'DEAL_COUNTERPARTY_CONFLICT':
        excluded.update(i.get('inquiry_id') for i in same_bond)
    available = [i for i in same_bond if not _is_focus_closed(state, i) and i.get('inquiry_id') not in excluded]
    candidates = [i for i in available if _ticket_party_fits_inquiry(i, deal_dict, message)]
    refs = _lot_reference_ids(message, _build_reference_context(state, message))
    prices = (deal_dict.get('yield_pct'), deal_dict.get('net_price'), deal_dict.get('full_price'))
    matched_inq = _inquiry_lot(candidates, refs, deal_dict.get('our_direction'), prices, volume, ticket=True)
    if not matched_inq and not (refs or receipt_issue or product_conflicts):
        matched_inq = _confirmed_receipt_target(state, candidates, deal_dict, message) if len(available) == 1 else None
        if matched_inq:
            matched_inq['fields'].update({k: deal_dict.get(k) for k in _OFFER_PRICE_KEYS})
            matched_inq['fields'].update(volume_wan=volume, our_price_form=deal_dict.get('price_form') or (
                '收益率' if prices[0] is not None else '净价' if prices[1] is not None else '全价'))
            matched_inq['receipt_terms_message_id'] = mid
    # 只有其他条件足以定位的询价才报告主体冲突，不能给同券、另一方向的报价附加警示。
    if (matched_inq is None and len(candidates) < len(available) and _dialog_institution(message)
            and _inquiry_lot(available, refs, deal_dict.get('our_direction'), prices, volume, ticket=True)):
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'target_ref': deal_id, 'source': 'deal_terms',
            'code': 'DEAL_COUNTERPARTY_CONFLICT', 'reason': '交易机构与原询价不一致，已独立保留，未核销原询价',
        })
    if matched_inq is not None:
        attr_lvl = 'L2_REPLY_REFERENCE' if refs else 'L1_EXPLICIT_BOND'
        attr_rsn = f"成交{('券码' if deal_code_clean and matched_inq['fields'].get('bond_code') else '债券简称')}匹配询价单 {matched_inq['inquiry_id']}"
        if matched_inq.get('receipt_terms_message_id') == mid:
            attr_rsn += '，双方已确认，按本日回单补齐价量'
    # S6 保守回退仅允许无券码的唯一目标，机器人确认也不得忽略已知不同券码。
    #    只有当日无同券在途可核销询价(not available)、无同券产品冲突(not product_conflicts)、候选唯一、
    #    询价无券码、状态 matched、去掉两位年份后券名相同、价量方向与成交单完全一致时才挂上，并用成交单的券码券名回写询价。
    s6_fallback = False
    if (not available and not refs and matched_inq is None and deal_name_norm
            and not receipt_issue and not independent and not product_conflicts):
        fb_cands = _deal_fallback_inquiry_candidates(state, deal_dict, deal_name_norm, _norm_deal_bond_name, message)
        if len(fb_cands) == 1 and _ticket_party_fits_inquiry(fb_cands[0], deal_dict, message):
            matched_inq = fb_cands[0]
            s6_fallback = True
            attr_lvl = 'L1_EXPLICIT_BOND'
            attr_rsn = (
                f"成交单券名年份与询价单 {matched_inq['inquiry_id']} 不同，但去年份后券名、价、量、方向完全一致且候选唯一，"
                f"按成交单券码券名回写"
            )

    if (matched_inq and matched_inq['fields'].get('our_direction_source')=='default_bid'
            and deal_dict.get('our_direction') not in ('bid','ofr')):
        # 默认值仅用于展示。没有独立方向证据的单据不能核量或变成成交。
        issues.append({'message_id':mid,'code':'DEAL_DIRECTION_UNRESOLVED','source':'deal_terms'})
        attribution_records.append(('UNRESOLVED','仅有默认方向，未核量'))
        return
    rel_qid = None
    credited = 0.0
    proposal_before = None
    if group_order is not None and (not matched_inq or matched_inq is group_order) and not (receipt_issue or product_conflicts):
        # 只从入轮时的同一个询价取身份。分笔处理完再统一关掉这张询价。
        matched_inq = copy.deepcopy(group_order)
    if matched_inq is not None:
        proposal_before = _proposal_snapshot(matched_inq['fields'])
        fields = matched_inq['fields']
        if deal_code_clean and not fields.get('bond_code'):
            fields['bond_code'] = deal_code_clean
            if deal_dict.get('bond_name'):
                fields['bond_name'] = deal_dict['bond_name']
        elif s6_fallback and deal_dict.get('bond_name'):
            fields['bond_name'] = deal_dict['bond_name']
        if deal_code_clean and not fields.get('market'):
            fields['market'] = deal_dict.get('market') or split_code_market(deal_dict['bond_code'])[1]
        elif s6_fallback and deal_dict.get('market') and not fields.get('market'):
            fields['market'] = deal_dict['market']
        rel_qid = _accepted_quote_id(state,matched_inq,message)
        stage = deal_dict.get('confirmation_stage')
        d_vol = deal_dict.get('volume_wan') or 0.0
        formal = stage in ('broker_ticket', 'summary_ticket')
        credited = d_vol if formal else 0.0
        matched_inq['closed_deal_id'] = deal_id
        _close_inquiry_amount(matched_inq, d_vol, formal=formal, stated=formal)
        matched_inq.pop('has_pending_ask', None)
        if deal_dict.get('broker_raw') and not matched_inq['fields'].get('broker_raw'):
            matched_inq['fields']['broker_raw'] = deal_dict['broker_raw']
        if deal_dict.get('counterparty_name'):
            matched_inq['fields']['counterparty_institution_raw'] = deal_dict['counterparty_name']
            matched_inq['fields']['counterparty_institution_from_session'] = False
        _enrich_inquiry_bid_ofr_highlight(matched_inq)
        matched_inq['version'] += 1
        matched_inq['updated_message_id'] = mid
        if mid not in matched_inq['source_message_ids']:
            matched_inq['source_message_ids'].append(mid)
        _set_focus(state, None)
        state['last_closed_inquiry_id'] = matched_inq['inquiry_id']
        state['last_closed_deal_id'] = deal_id
        state['last_closed_turn_seq'] = state.get('turn_seq', 0)
        state['last_closed_stage'] = deal_dict.get('confirmation_stage')
        target_inquiry_ids.append(matched_inq['inquiry_id'])
        _link_message_entity(state, mid, matched_inq['inquiry_id'])
        attribution_records.append((attr_lvl, attr_rsn))
    elif not same_bond and not refs:
        anc_k = _field_anchor_key(state, deal_dict)
        if anc_k:
            rel_qid = state['bond_anchors'][anc_k].get('last_quote_id')

    # 补齐现券成交要素（行权字段严格只看当前格式化成交要素自身报价中的『行权』字样，绝不从历史锚点猜测或默认赋为『非行权』）
    anc_for_deal = None
    anc_k_deal = _field_anchor_key(state, deal_dict)
    if anc_k_deal:
        anc_for_deal = state['bond_anchors'].get(anc_k_deal)
    inq_f = matched_inq['fields'] if matched_inq else {}
    enriched_deal = {k: v for k, v in deal_dict.items() if k != 'evidence_text'}
    if not enriched_deal.get('bond_name') and inq_f.get('bond_name') and deal_code_clean:
        enriched_deal['bond_name'] = inq_f['bond_name']
    if not enriched_deal.get('tenor_raw'):
        enriched_deal['tenor_raw'] = inq_f.get('tenor_raw') or (anc_for_deal or {}).get('tenor_raw')
    ex_f = enriched_deal.get('exercise_flag')
    enriched_deal['exercise_type'] = ex_f
    enriched_deal['is_exercise'] = True if ex_f == '行权' else (False if ex_f == '到期' else None)
    if not enriched_deal.get('our_direction'):
        enriched_deal['our_direction'] = inq_f.get('our_direction')
    if enriched_deal.get('our_direction') not in ('bid', 'ofr'):
        issues.append({
            'message_id': mid, 'deal_id': deal_id, 'code': 'DEAL_DIRECTION_UNRESOLVED',
            'source': 'deal_terms', 'target_ref': deal_id, 'reason': '本方买卖方向待核',
        })
    _map_ticket_parties(enriched_deal, profile)
    if not product_evidence and enriched_deal.get('our_direction') in ('bid', 'ofr'):
        product_evidence = _deal_products(message, enriched_deal, None, issues, start=ticket_start, end=ticket_end)
    if not enriched_deal.get('our_account_raw') and inq_f.get('our_account_raw'):
        enriched_deal['our_account_raw'] = inq_f['our_account_raw']
    enriched_deal['our_direction_cn'] = (
        '买入(收券)' if enriched_deal.get('our_direction') == 'bid'
        else ('卖出(出券)' if enriched_deal.get('our_direction') == 'ofr' else None)
    )
    p_form, _pv, p_disp = format_deal_price_display(
        enriched_deal.get('yield_pct'),
        net_price=enriched_deal.get('net_price'),
        full_price=enriched_deal.get('full_price'),
        price_form=enriched_deal.get('price_form'),
    )
    enriched_deal['price_form'] = p_form
    enriched_deal['price_display'] = p_disp
    if not enriched_deal.get('clearing_time'):
        enriched_deal['clearing_time'] = enriched_deal.get('settlement_raw') or inq_f.get('settlement_raw')
    if not enriched_deal.get('settlement_raw') and enriched_deal.get('clearing_time'):
        enriched_deal['settlement_raw'] = enriched_deal['clearing_time']
    enrich_delivery_date_fields(enriched_deal, message.get('message_time'))
    if not enriched_deal.get('counterparty_name'):
        enriched_deal['counterparty_name'], enriched_deal['counterparty_from_session'] = (
            _inquiry_counterparty(inq_f, message)
        )

    deal_entity = {
        'deal_id': deal_id,
        'version': 1,
        'inquiry_id': matched_inq['inquiry_id'] if matched_inq else None,
        'credited_volume_wan': credited,
        **({'proposal_before_confirmation': proposal_before} if proposal_before else {}),
        'quote_id': rel_qid,
        'status': 'confirmed',
        'source_message_id': mid,
        'confirmation_stage': deal_dict.get('confirmation_stage'),
        'confirmation_chain': [{'stage': deal_dict.get('confirmation_stage'), 'message_id': mid}],
        **({'product_evidence': product_evidence} if product_evidence else {}),
        'fields': enriched_deal,
        'evidence_text': str(deal_dict.get('evidence_text') or '')[:200],
    }
    state['deals'].append(deal_entity)
    _remember_new_deal(state, deal_entity)
    deal_results.append(copy.deepcopy(deal_entity))
    current_items.append(copy.deepcopy(deal_entity))
    _link_message_entity(state, mid, deal_id)
    new_anc = _upsert_bond_anchor(
        state,
        bond_code=deal_dict.get('bond_code'),
        market=deal_dict.get('market'),
        bond_name=deal_dict.get('bond_name'),
        tenor_raw=deal_dict.get('tenor_raw'),
        exercise_flag=deal_dict.get('exercise_flag'),
        last_yield_pct=deal_dict.get('yield_pct'),
        inquiry_id=matched_inq['inquiry_id'] if (s6_fallback and matched_inq) else None,
        message_id=mid,
    )
    if s6_fallback and matched_inq:
        miid = matched_inq['inquiry_id']
        new_key = new_anc.get('bond_key')
        for ak, anc in (state.get('bond_anchors') or {}).items():
            if ak != new_key and anc.get('last_inquiry_id') == miid:
                anc['last_inquiry_id'] = None
    tag = 'MATCH_CONFIRM' if deal_dict.get('confirmation_stage') in ('first_confirm', 'double_confirm', 'robot_confirm') else 'DEAL_REPORT'
    if tag not in intents:
        intents.append(tag)
