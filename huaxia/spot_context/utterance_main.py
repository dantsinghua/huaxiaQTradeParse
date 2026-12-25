"""现券上下文引擎：口语解析逐行阶段 D（状态归约）与 _process_utterance_text 主编排器。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, AVAILABILITY_ASK_RE, BOND_CODE_FULL_RE, CONDITIONAL_RE, CONFIRM_NEGATION_GUARD_RE,
        QUESTION_MARKER_RE, _AMEND_REFUSAL, _DEAL_AMEND_ARM_RE, _EXPLICIT_QUOTE_DIR_RE, _INDEPENDENT_OFFER,
        _LOCKED_DEAL_FIELD_AMEND_RE, _LOT_ACTION_RE, _LOT_POSITION, _NEW_INQUIRY_VOLUME_RE, _NEW_TRADE_RE,
        _NON_DEAL_CHANGE, _OFFER_PRICE_KEYS, _REFUSED_TERMS_RE, _RELAYED_SIZE, _ambiguous_name_in_message,
        _amends_deal_volume, _deal_exercise_flag, _extract_deal_counterparty, _inquiry_matches_bond,
        _is_trial_price, _matches_anchor, _put_market_prices, _set_size_parts, _strip_confirm_decor,
        enrich_delivery_date_fields, extract_identity_profile, infer_market,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _align_accepted_price, _alloc_id, _anchor_reference_yield, _bond_key, _business_date,
        _closed_quote_ids, _deal_bond_same, _deal_for_inquiry, _deal_on_message_day, _dialog_signature,
        _enrich_inquiry_bid_ofr_highlight, _inquiry_by_id, _inquiry_has_deal, _is_focus_closed,
        _is_group_third_party_cross_match, _link_message_entity, _live_deals, _mention_price, _mentioned_terms,
        _message_epoch_hours, _num_close, _same_recent_dialog, _set_focus, _stamp_counter_market_from_anchor,
        _stated_bond_matches_deal, _stated_price_matches_deal, _take_size_from_mention, _upsert_bond_anchor,
        _valid_trade_size,
    )
    from huaxia.spot_context.reference_ctx import (
        _ReportCtx, _ack_core, _flag_our_direction_conflict, _lot_reference_ids, _our_deal_word_direction,
        _priced_mention_volume, _reference_bond_keys, _reply_targets_deal,
    )
    from huaxia.spot_context.inquiry_ops import (
        _counter_accepts_quoted_size, _inquiry_lot, _link_inquiry_to_fuzzy_if_candidate, _lot_anchor,
        _market_observation, _price_for_counter_size, _record_amendment,
    )
    from huaxia.spot_context.quote_ops import (
        _can_supplement_exercise, _confirmation_direction, _counter_book_leg_for_reply, _ingest_market_quote,
        _select_volume_lot,
    )
    from huaxia.spot_context.amend_ops import (
        _apply_deal_amendment, _implicit_amend_candidates, _unique_amend_deal,
    )
    from huaxia.spot_context.deal_ops import _emit_oral_done_deal, _renewed_counter_price
    from huaxia.spot_context.collective_ops import _parse_account_allocation
    from huaxia.spot_context.utterance_prelude import (
        _utterance_hold_account, _utterance_line_prelude, _utterance_prepare_message,
        _utterance_reject_confirmation,
    )
    from huaxia.spot_context.utterance_confirm import _utterance_line_confirm
    from huaxia.spot_context.utterance_quotes import _utterance_line_extract_slots

def _utterance_line_reduce(uctx: dict, lctx: dict) -> None:
    """口语解析逐行阶段 D：盘口更新、分批确认、独立单修订、锁定成交修订/重开与询价创建更新。"""
    state = uctx['state']
    message = uctx['message']
    mid = uctx['mid']
    identity_profile = uctx['identity_profile']
    refs = uctx['refs']
    referenced = uctx['referenced']
    rep = uctx['rep']
    sent_reference = uctx['sent_reference']
    same_message_quote = uctx['same_message_quote']
    same_message_anchor = uctx['same_message_anchor']
    lot_bonds = uctx['lot_bonds']
    quote_results = uctx['quote_results']
    amendment_results = uctx['amendment_results']
    deal_results = uctx['deal_results']
    current_items = uctx['current_items']
    intents = uctx['intents']
    issues = uctx['issues']
    attribution_records = uctx['attribution_records']
    target_inquiry_ids = uctx['target_inquiry_ids']
    target_quote_ids = uctx['target_quote_ids']
    target_fuzzy_inquiry_ids = uctx['target_fuzzy_inquiry_ids']
    gate_reasons = uctx['gate_reasons']
    raw_ln = lctx['raw_ln']
    is_sent = lctx['is_sent']
    line_message = lctx['line_message']
    ln = lctx['ln']
    seg_rec = lctx['seg_rec']
    seg_text_base = lctx['seg_text_base']
    availability = lctx['availability']
    line_has_pending_ask = lctx['line_has_pending_ask']
    line_had_conditional_stripped = lctx['line_had_conditional_stripped']
    settlement_raw = lctx['settlement_raw']
    account_raw = lctx['account_raw']
    pre_alias_text = lctx['pre_alias_text']
    explicit_ancs = lctx['explicit_ancs']
    new_code = lctx['new_code']
    new_mkt = lctx['new_mkt']
    new_name = lctx['new_name']
    volume_wan = lctx['volume_wan']
    size_evidence = lctx['size_evidence']
    invalid_size = lctx['invalid_size']
    size_parts = lctx['size_parts']
    raw_vol_token = lctx['raw_vol_token']
    dual_broker_m = lctx['dual_broker_m']
    you_side_m = lctx['you_side_m']
    digit_tokens = lctx['digit_tokens']
    target_inq = lctx['target_inq']
    target_anc = lctx['target_anc']
    attr_level = lctx['attr_level']
    attr_reason = lctx['attr_reason']
    tranche = lctx['tranche']
    our_dir = lctx['our_dir']
    speaker_side = lctx['speaker_side']
    anchor_ref_y = lctx['anchor_ref_y']
    price_form_detected = lctx['price_form_detected']
    net_price = lctx['net_price']
    full_price = lctx['full_price']
    yield_pct = lctx['yield_pct']
    counter_override_y = lctx['counter_override_y']
    price_notation = lctx['price_notation']
    raw_price_token = lctx['raw_price_token']
    reaffirmed = lctx['reaffirmed']
    pending_unanchored_tok = lctx['pending_unanchored_tok']
    has_done_tail = lctx['has_done_tail']
    has_take_confirm = lctx['has_take_confirm']
    is_standalone_trade_tuple = lctx['is_standalone_trade_tuple']
    standalone_reply_cand = lctx['standalone_reply_cand']
    deal_ex_flag = lctx['deal_ex_flag']
    deal_cp_name = lctx['deal_cp_name']
    has_inquiry_slot = lctx['has_inquiry_slot']
    sale = lctx['sale']
    # R5: 只让同句尾部的可执行报价更新行情。定向提议留给询价分支。
    if (
        not is_sent
        and same_message_quote is not None
        and same_message_anchor is not None
        and target_inq is None
        and not (new_code or new_name)
        and not dual_broker_m
        and not re.search(r'(?:你们?|您|我(?:们|方|这边)?)\s*(?:bid|ofr|offer)|给你|给我|(?<![A-Za-z])(?:tkn|taken|gvn|given)(?![A-Za-z])', ln, re.I)
        and not has_done_tail
    ):
        sq_id = same_message_quote['quote_id']
        # 原盘口和同句尾部更新是两个时点。仅在本次输出留下前值，下一轮只使用更新后的报价。
        qf = copy.deepcopy(same_message_quote['fields'])
        target_side = speaker_side or ('bid' if qf.get('quote_side') == 'bid' else 'ofr')
        if speaker_side and not sale:
            other = 'bid' if speaker_side == 'ofr' else 'ofr'
            qf['quote_side'] = speaker_side
            qf[other + '_yield_pct'] = qf[other + '_volume_wan'] = None
            qf[other + '_volume_parts_wan'] = []
            qf.pop(other + '_price_yuan', None)
            if qf.get('market_prices'):
                qf['market_prices'].pop(other, None)
        if yield_pct is not None:
            # 明确报新价没有报量时不能沿用旧量。市场成交参考不构成新的挂单。
            if not _num_close(qf.get(target_side + '_yield_pct'), yield_pct) and volume_wan is None:
                qf[target_side + '_volume_wan'] = None
                qf[target_side + '_volume_parts_wan'] = []
            qf[target_side + '_yield_pct'] = yield_pct
            if 'market_prices' in qf:
                qf['market_prices'][target_side] = {'kind': 'Y', 'value': yield_pct}
        if volume_wan is not None:
            qf[target_side + '_volume_wan'] = volume_wan
            qf[target_side + '_volume_parts_wan'] = [volume_wan]
        if sale:
            qf['quote_side'] = 'bilateral' if qf.get('bid_yield_pct') is not None else 'ofr'
        qf['yield_pct'] = qf.get(target_side + '_yield_pct')
        qf['volume_wan'] = qf.get(target_side + '_volume_wan')
        if qf.get('market_prices'):
            _put_market_prices(qf, qf['market_prices'])
        qf['has_trailing_phrase'] = True
        for q_list in (state['quotes'], quote_results, current_items):
            for q_item in reversed(q_list):
                if q_item.get('quote_id') == sq_id and not q_item.get('deal_id') and not q_item.get('inquiry_id'):
                    if q_list is quote_results:
                        q_item.setdefault('book_before_tail', {
                            k: v for k, v in q_item['fields'].items() if v is not None and k in (
                                'bid_yield_pct', 'ofr_yield_pct', 'bid_volume_wan', 'ofr_volume_wan',
                                'market_prices', 'price_notation', 'bid_price_yuan', 'ofr_price_yuan',
                            )
                        })
                    q_item['fields'] = copy.deepcopy(qf)
                    break
        upd_bid_y, upd_ofr_y = qf.get('bid_yield_pct'), qf.get('ofr_yield_pct')
        _upsert_bond_anchor(
            state,
            bond_code=same_message_anchor.get('bond_code'),
            market=same_message_anchor.get('market'),
            bond_name=same_message_anchor.get('bond_name'),
            quote_side=qf.get('quote_side'),
            bid_yield_pct=upd_bid_y,
            ofr_yield_pct=upd_ofr_y,
            bid_volume_wan=qf.get('bid_volume_wan'),
            ofr_volume_wan=qf.get('ofr_volume_wan'),
            last_yield_pct=yield_pct if yield_pct is not None else (upd_ofr_y if upd_ofr_y is not None else upd_bid_y),
            quote_id=sq_id,
            message_id=mid,
        )
        if seg_rec is not None:
            seg_rec.target_refs.append(sq_id)
            seg_rec.speech_act = 'QUOTE_PROPOSE'
            seg_rec.written_fields.append('quote_supplement')
        return

    # === 状态归约：区分「对手方新报单边行情」、「对既有询价改价/改量/对峙/补要素」与「新建询价」===
    if target_inq and not referenced and _ambiguous_name_in_message(message, target_inq):
        target_inq = None
    eff_code = new_code or (target_anc or {}).get('bond_code') or (target_inq['fields'].get('bond_code') if target_inq else None)
    eff_mkt = new_mkt or (target_anc or {}).get('market') or (target_inq['fields'].get('market') if target_inq else infer_market(eff_code or ''))
    eff_name = new_name or (target_anc or {}).get('bond_name') or (target_inq['fields'].get('bond_name') if target_inq else None)

    # 情况 A：对手方发来含明确券码/券名的单行新报价且当前无该券活跃询价（不含『给你/给我』定向意向）
    directed_intent = bool(re.search(r'给你|给我', ln))
    publish_sale = sale and (eff_code or eff_name)
    explicit_single = (
        speaker_side in ('bid', 'ofr') and not (dual_broker_m or you_side_m)
        and bool(re.search(r'(?<![a-z])(?:bid|ofr|offer)(?![a-z])|买入|卖出|(?<![发退需不想])(?:出|卖|收|买|要)(?=\s*\d|请示|$)', ln, re.I))
    )
    named_side_quote = (
        explicit_single and (new_code or new_name or explicit_ancs)
        and any(p is not None for p in (yield_pct, net_price, full_price)) and volume_wan and not _LOT_ACTION_RE.search(ln)
        and not (QUESTION_MARKER_RE.search(ln) or CONDITIONAL_RE.search(ln))
    )
    if (not is_sent and (publish_sale or ((new_code or new_name) and target_inq is None) or named_side_quote)
            and not has_done_tail and not directed_intent):
        q_side = speaker_side or 'ofr'
        q_single = {
            'bond_code': eff_code,
            'market': eff_mkt,
            'bond_name': eff_name,
            'tenor_raw': None,
            'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else None),
            'quote_side': q_side,
            'side_source': 'explicit' if explicit_single else 'default',
            'bid_yield_pct': yield_pct if q_side == 'bid' else None,
            'ofr_yield_pct': yield_pct if q_side != 'bid' else None,
            'bid_volume_wan': volume_wan if q_side == 'bid' else None,
            'ofr_volume_wan': volume_wan if q_side != 'bid' else None,
            'bid_volume_parts_wan': (size_parts or [volume_wan]) if (q_side == 'bid' and volume_wan) else [],
            'ofr_volume_parts_wan': (size_parts or [volume_wan]) if (q_side != 'bid' and volume_wan) else [],
            'yield_pct': yield_pct,
            'volume_wan': volume_wan,
            'net_price': net_price,
            'full_price': full_price,
            'valuation_cnbd': None,
            'valuation_csi': None,
            'coupon_pct': None,
            'rating_raw': None,
            'settlement_raw': settlement_raw,
            'broker_raw': None,
            'price_notation': price_notation or 'ABSOLUTE',
            'raw_price_token': raw_price_token,
            'anchor_yield_pct': yield_pct,
            'tags': [],
            'evidence_text': ln,
        }
        if publish_sale:
            q_single['side_source'] = 'explicit'
            q_single['market_prices'] = {'ofr': {'kind': 'Y', 'value': yield_pct}}
        elif yield_pct is None and (net_price is not None or full_price is not None):
            leg = {'kind': 'N', 'value': net_price} if net_price is not None else {'kind': 'F', 'value': full_price}
            _put_market_prices(q_single, {q_side: leg})
        q_ent = _ingest_market_quote(state, q_single, line_message, quote_results, amendment_results, current_items,
                                     intents, target_inquiry_ids=target_inquiry_ids)
        target_quote_ids.append(q_ent['quote_id'])
        if seg_rec is not None:
            seg_rec.target_refs.append(q_ent['quote_id'])
            seg_rec.speech_act = 'QUOTE_PROPOSE'
            seg_rec.written_fields.append('quote')
        attribution_records.append(('NEW_ENTITY', f"新增对手方单券行情 {eff_code or ''} {eff_name or ''}".strip()))
        return

    prices = (yield_pct, net_price, full_price)
    if (not referenced and is_sent and not volume_wan
            and _market_observation(state, message, target_inq, our_dir, yield_pct)):
        iid = target_inq['inquiry_id']
        state['sources'][mid]['observed_market'] = {'inquiry_id': iid, 'side': our_dir, 'yield_pct': yield_pct}
        _set_focus(state, iid)
        target_inquiry_ids.append(iid)
        _link_message_entity(state, mid, iid)
        intents.append('CHAT')
        gate_reasons.append('HOLD_CHAT')
        attribution_records.append((attr_level, '本方转述对侧行情，不改变询价方向或议价'))
        return
    lot_key = _bond_key(eff_code, eff_name)
    explicit_lot = bool(
        is_sent and lot_key in (lot_bonds or ()) and (new_code or new_name or explicit_ancs)
        and our_dir and volume_wan and any(p is not None for p in prices) and not _LOT_ACTION_RE.search(ln)
    )
    if target_anc and explicit_lot and target_anc.get('book_source') == 'received':
        # 锚点只记最后一档。逐笔在最近一次同券报价中选对侧同价档，避免把末档复制给整批。
        last = next((q for q in reversed(state['quotes']) if q['quote_id'] == target_anc.get('last_quote_id')), None)
        if last:
            opposite = 'ofr' if our_dir == 'bid' else 'bid'
            matched = [
                q for q in state['quotes']
                if q.get('source_message_id') == last.get('source_message_id')
                and q.get('status') == 'active' and _matches_anchor(q, target_anc)
                and _num_close(q['fields'].get(opposite + '_yield_pct'), yield_pct)
                and q['quote_id'] not in target_quote_ids
            ]
            exact = [q for q in matched if _num_close(q['fields'].get(opposite + '_volume_wan'), volume_wan)]
            matched = exact or matched
            if len(matched) == 1:
                target_anc = _lot_anchor(target_anc, matched[0])
            else:
                target_anc = {**target_anc, 'last_quote_id': None, 'book_source': None}

    identify_lot = explicit_lot or (target_inq and (
        new_code or new_name or explicit_ancs or refs or any(p is not None for p in prices)
    ))
    if identify_lot and not (target_inq and _is_focus_closed(state, target_inq)):
        same_bond = [i for i in state['inquiries'] if _inquiry_matches_bond(i, eff_code, eff_name, eff_mkt)]
        candidates = [i for i in same_bond if not _is_focus_closed(state, i)]
        # 同券独立报另一侧不继承先前询价的量和议价，原单即使已达成但未收到回执也保留。
        named_offer = (
            is_sent and explicit_single and (new_code or new_name or explicit_ancs)
            and our_dir in ('bid', 'ofr') and any(p is not None for p in prices)
            and not (refs or referenced or has_take_confirm or has_done_tail or _LOT_ACTION_RE.search(ln)
                     or re.search(r'改|调|换|更正|报错|写错', ln))
        )
        other_side = [
            i for i in candidates if i.get('our_participated')
            and i['fields'].get('our_direction') in ('bid', 'ofr')
            and i['fields'].get('our_direction') != our_dir
            and i['fields'].get('our_direction_source') != 'default_bid'
        ] if named_offer else []
        if explicit_lot:
            candidates = [i for i in candidates if i.get('updated_message_id') != mid and _num_close(i['fields'].get('volume_wan'), volume_wan)]
            target_inq = _inquiry_lot(candidates, refs, our_dir, prices, volume_wan)
        elif other_side and len(other_side) == len(candidates):
            target_inq = None
            target_anc = None
            attr_level, attr_reason = 'NEW_ENTITY', '本方同券另报反向价格，独立询价'
        elif other_side and len(other_side) + 1 == len(candidates) and not (lot_bonds or refs):
            target_inq = next(i for i in candidates if i not in other_side)
        elif len(candidates) > 1 or any(
            i is not target_inq and i.get('created_message_id') == target_inq.get('created_message_id')
            for i in same_bond
        ):
            target_inq = _inquiry_lot(candidates, refs, our_dir, prices, volume_wan, counter=not is_sent)
            if target_inq is None:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
                gate_reasons.append('NO_TARGET')
                attribution_records.append(('UNRESOLVED', '同券多档未能唯一确定修改目标'))
                return

    partial_take = is_sent and not line_had_conditional_stripped and bool(re.search(r'点\s*\d|点吧|给我|要\s*\d', ln))
    selected_lot = None
    if (not line_had_conditional_stripped and (
            has_done_tail or is_sent and (has_take_confirm or partial_take or re.search(r'(?:要|拿|收|买|卖|给你)\s*\d', ln)))):
        lot_dir = our_dir or ((target_inq or {}).get('fields') or {}).get('our_direction')
        if has_done_tail or _LOT_POSITION.search(ln):
            lot_dir, conflict = _confirmation_direction(
                state, line_message, target_anc, target_inq, ln, our_dir, prices,
            )
            if conflict:
                issues.append({'message_id': mid, 'code': conflict})
                gate_reasons.append(conflict)
                state['sources'][mid]['invalid_terms'] = True
                intents.append('CHAT')
                return
            our_dir = lot_dir
        lot_side = 'bid' if lot_dir == 'ofr' else 'ofr'
        selected_lot = _select_volume_lot(state, target_anc, target_inq, lot_side, ln)
        if selected_lot is not None:
            if (not selected_lot or not target_anc or (volume_wan or 0) > selected_lot['volume_wan']
                    or any(p is not None and not _num_close(p, selected_lot['price']) for p in prices)
                    or CONFIRM_NEGATION_GUARD_RE.search(ln) or QUESTION_MARKER_RE.search(raw_ln)):
                issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                gate_reasons.append('DEAL_VOLUME_CONFLICT')
                state['sources'][mid]['invalid_terms'] = True
                intents.append('CHAT')
                return
            price_form_detected = selected_lot['price_form']
            yield_pct, net_price, full_price = prices = tuple(
                selected_lot['price'] if form == price_form_detected else None for form in ('收益率', '净价', '全价'))
            target_anc = {**target_anc, lot_side + '_volume_wan': selected_lot['volume_wan'],
                          'net_price': net_price, 'full_price': full_price,
                          'exercise_flag': selected_lot.get('exercise_flag')}
            volume_wan = volume_wan or selected_lot['volume_wan']
            has_take_confirm, partial_take = True, False
    if volume_wan is not None or has_done_tail or has_take_confirm or partial_take or re.search(r'(?<![a-z])done|我点|给我|给你', ln, re.I):
        book_limit = selected_lot['volume_wan'] if selected_lot else None
        if is_sent and not target_inq and target_anc and target_anc.get('book_source') == 'received':
            book_limit = target_anc.get('bid_volume_wan' if our_dir == 'ofr' else 'ofr_volume_wan')
        if _utterance_reject_confirmation(uctx, lctx, 
            target_inq, volume_wan, size_evidence,
            unqualified=(has_take_confirm or has_done_tail or partial_take) and not (
                new_code or new_name or explicit_ancs or any(p is not None for p in prices)
            ),
            partial=not has_done_tail and not (has_take_confirm and not partial_take), book_limit=book_limit,
            unpriced_done=has_done_tail and all(p is None for p in prices),
        ):
            return
        if partial_take and not has_done_tail and volume_wan is not None:
            limit = target_inq['fields'].get('counter_volume_wan') if target_inq else book_limit
            if limit is not None and volume_wan > limit:
                # 超量的本方需求仍可继续议价，不承接价格，也不触发拍板。
                has_take_confirm = False
                partial_take = False
                if target_inq is not None and not _is_focus_closed(state, target_inq):
                    target_inq['status'] = 'negotiating'

    # 仅本方户名，未找到唯一可补的询价。保留本轮事实，不借历史行情另开单或向多笔成交分配。
    account_only = (account_raw and volume_wan is None and not any(p is not None for p in prices)
                    and not (our_dir or settlement_raw or has_done_tail or has_take_confirm))
    if account_only and not target_inquiry_ids:
        if not (new_code or new_name or explicit_ancs or referenced):
            active = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
            last = state.get('seen_message_ids') or []
            tickets = [d for d in _live_deals(state) if len(last) >= 2 and d.get('source_message_id') == last[-2]]
            # 单笔正式回执紧接的补户名可明确归属。多笔在谈时禁止仅按时间先后选一笔。
            if len(tickets) == 1 and tickets[0].get('confirmation_stage') == 'broker_ticket':
                target_inq = _inquiry_by_id(state, tickets[0].get('inquiry_id'))
            elif len(active) == 1:
                target_inq = active[0]
                attr_level, attr_reason = 'L3_UNIQUE_ACTIVE', '单独补户名归属唯一未结询价'
            elif len(active) > 1 or len(tickets) > 1:
                # 同一轮多张回执可能各有唯一父询价，最后一张并不代表整批。
                target_inq = None
        # 一张父询价有多笔成交时，指定父询价或券名也不能授权对每张成交单补同一个户名。
        if target_inq and _inquiry_has_deal(state, target_inq) and _deal_for_inquiry(state, target_inq) is None:
            target_inq = None
    if account_only and target_inq is None and not target_inquiry_ids:
        allocation = _parse_account_allocation(ln, _live_deals(state))
        _utterance_hold_account(uctx, account_raw, 'remainder' if allocation and allocation.get('remainder_account') else 'single')
        if seg_rec is not None:
            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
        return

    # DIR-P0-3：群聊中两段不同外部发言人的 received 消息（无我方参与且未点名本方机构），禁止撮合为我方成交或合并入第三方询价
    if _is_group_third_party_cross_match(state, line_message, target_inq, target_anc, raw_ln, identity_profile):
        gate_reasons.append('GROUP_THIRD_PARTY')
        if rep is not None:
            rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        attribution_records.append(('NONE', '群聊外部第三方之间交互且无本方参与，不撮合为本方询价或成交'))
        return

    # 询价退出焦点后，旧行情仍可定位到同一只券。双方的裸量、同价量或补清算
    # 都先核对已成交对象，不能仅凭行情锚点新建询价。明确的独立报量仍按 S3 处理。
    independent = bool((_INDEPENDENT_OFFER.search(raw_ln) or _NEW_TRADE_RE.search(raw_ln))
                       and (volume_wan is not None or yield_pct is not None
                            or net_price is not None or full_price is not None)
                       and not (has_take_confirm or has_done_tail or _amends_deal_volume(raw_ln)
                                or CONDITIONAL_RE.search(raw_ln) or _REFUSED_TERMS_RE.search(raw_ln)))
    new_inquiry_speech = bool(independent or tranche or _NEW_INQUIRY_VOLUME_RE.search(ln))
    # 无父询价的独立中介单允许引用、前置声明或明确修改量、清算和行权。券价方向与机构固定。
    if (
        target_inq is None
        and not new_inquiry_speech
        and not has_take_confirm
        and not has_done_tail
        and same_message_quote is None
    ):
        standalone_reply_deal = standalone_reply_cand if (standalone_reply_cand is not None and not standalone_reply_cand.get('inquiry_id')) else None
        standalone_hit = None
        if standalone_reply_deal is not None:
            standalone_hit = standalone_reply_deal
        elif not referenced:
            cand_unique = _unique_amend_deal(state, line_message)
            if cand_unique is not None and not cand_unique.get('inquiry_id'):
                standalone_hit = cand_unique
            elif eff_code or eff_name:
                stated_b = {'bond_code': eff_code, 'bond_name': eff_name, 'market': eff_mkt}
                same_bond_deals = [
                    d for d in _implicit_amend_candidates(state, line_message, raw_ln)
                    if _deal_bond_same(d['fields'], stated_b)
                ]
                if len(same_bond_deals) == 1 and not same_bond_deals[0].get('inquiry_id'):
                    standalone_hit = same_bond_deals[0]
        if standalone_hit is not None:
            st_fields = standalone_hit.get('fields') or {}
            st_ex_flag = deal_ex_flag
            st_cp_name = deal_cp_name
            st_amendable = bool(volume_wan is not None or settlement_raw or st_ex_flag or st_cp_name)
            st_explicit_amend_speech = bool(
                _amends_deal_volume(raw_ln)
                or (_LOCKED_DEAL_FIELD_AMEND_RE.search(ln) and not _AMEND_REFUSAL.search(ln))
                or (
                    bool(settlement_raw or st_ex_flag or st_cp_name)
                    and re.search(r'(?:改为|改成|改一下|改下|改|更正|调整|换成|换为)', ln)
                    and not _AMEND_REFUSAL.search(ln)
                )
            )
            st_authorized = bool(
                st_explicit_amend_speech
                or standalone_reply_deal is standalone_hit
                or state.get('pending_deal_amend_id') == standalone_hit.get('deal_id')
            )
            if st_authorized and not _NON_DEAL_CHANGE.search(raw_ln):
                stated_code_st = BOND_CODE_FULL_RE.search(pre_alias_text)
                if stated_code_st and st_fields.get('market') and stated_code_st[2].upper() != st_fields['market']:
                    issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                    gate_reasons.append('DEAL_LOCKED')
                    return
                st_bond_same = _stated_bond_matches_deal(st_fields, new_code, new_name)
                st_price_same = _stated_price_matches_deal(st_fields, yield_pct, net_price, full_price)
                st_dir_same = our_dir is None or our_dir == st_fields.get('our_direction')
                if st_bond_same and st_price_same and st_dir_same and st_amendable:
                    if volume_wan is not None and (
                        not _valid_trade_size(volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
                    ):
                        issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                        gate_reasons.append('DEAL_LOCKED')
                        return
                    st_lvl = 'L2_REPLY_REFERENCE' if standalone_reply_deal is standalone_hit else attr_level
                    amended = _apply_deal_amendment(
                        state,
                        standalone_hit,
                        line_message,
                        amendment_results,
                        volume_wan=volume_wan,
                        volume_parts_wan=size_parts,
                        settlement_raw=settlement_raw,
                        exercise_flag=st_ex_flag,
                        counterparty_name=st_cp_name,
                        attribution_level=st_lvl,
                    )
                    if amended:
                        current_items.append(copy.deepcopy(standalone_hit))
                        if deal_results is not None:
                            deal_results.append(copy.deepcopy(standalone_hit))
                        _link_message_entity(state, mid, standalone_hit['deal_id'])
                        if seg_rec is not None:
                            seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                            seg_rec.target_refs.append(standalone_hit['deal_id'])
                            seg_rec.written_fields.extend([
                                k for k in ('volume_wan', 'settlement_raw', 'counterparty_name', 'exercise_flag')
                                if (standalone_hit.get('fields') or {}).get(k) is not None
                            ])
                        if 'DEAL_AMEND' not in intents:
                            intents.append('DEAL_AMEND')
                        attribution_records.append((
                            st_lvl,
                            f"独立成交单同券同价同方向改成交 {standalone_hit['deal_id']}，不改债券、价格和交易方向",
                        ))
                        return
                else:
                    gate_reasons.append('DEAL_LOCKED')
                    if rep is not None:
                        rep.gate('DEAL_LOCKED')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                    attribution_records.append((
                        'DEAL_LOCKED',
                        f"独立成交单 {standalone_hit['deal_id']} 的债券、价格、交易方向不可修改",
                    ))
                    return
    if (target_inq is None and (eff_code or eff_name) and not new_inquiry_speech
            and not has_take_confirm and not has_done_tail and same_message_quote is None):
        stated = {'bond_code': eff_code, 'bond_name': eff_name, 'market': eff_mkt}
        prior = next((d for d in reversed(_live_deals(state))
                      if _deal_on_message_day(state, d, message) and _deal_bond_same(d['fields'], stated)), None)
        affirmative_size = (
            is_sent and volume_wan is not None and re.search(r'可以\s*\d|\d\s*可以', ln)
            and not CONFIRM_NEGATION_GUARD_RE.search(ln)
        )
        if (prior and not affirmative_size
                and (not our_dir or our_dir == prior['fields'].get('our_direction'))
                and _stated_price_matches_deal(prior['fields'], *prices)):
            gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('DEAL_LOCKED', '同券成交后的补充信息没有独立新询价依据'))
            return

    # 情况 B：同一条消息内显式重复点名同一券的多档/分笔独立询价（如 G357 5档阶梯bid）。
    # 已成交后的量要先分流：继续出/继续要/来拿是新询价的量；只有改量用语才改原成交的量。
    # 原成交的债券、价格、交易方向在两条路上都不改。
    same_msg_multi_leg = bool(
        target_inq is not None
        and target_inq.get('created_message_id') == mid
        and not refs and not _LOT_ACTION_RE.search(ln)
        and (new_code or new_name or explicit_ancs)
        and (yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None)
        and (
            (is_sent and (target_inq['fields'].get('yield_pct') is not None or target_inq['fields'].get('volume_wan') is not None))
            or (not is_sent and (target_inq['fields'].get('counter_yield_pct') is not None or target_inq['fields'].get('counter_volume_wan') is not None))
        )
    )
    locked_target = bool(
        target_inq is not None
        and (
            target_inq.get('deal_locked')
            or target_inq.get('status') == 'filled'
            or _inquiry_has_deal(state, target_inq)
        )
    )
    reply_deal = _reply_targets_deal(state, message) if locked_target and referenced else None
    deal_hit = None
    if locked_target:
        if reply_deal and reply_deal.get('inquiry_id') == target_inq['inquiry_id']:
            deal_hit = reply_deal
        elif not referenced:
            deal_hit = _deal_for_inquiry(state, target_inq)
    deal_fields = (deal_hit or {}).get('fields') or ((target_inq or {}).get('fields') or {})
    stated_code = BOND_CODE_FULL_RE.search(pre_alias_text)
    if (locked_target and stated_code and deal_fields.get('market')
            and stated_code[2].upper() != deal_fields['market']
            and (referenced or _amends_deal_volume(raw_ln))):
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        gate_reasons.append('DEAL_LOCKED')
        return
    bond_same = _stated_bond_matches_deal(deal_fields, new_code, new_name) if locked_target else True
    price_same = (
        _stated_price_matches_deal(deal_fields, yield_pct, net_price, full_price) if locked_target else True
    )
    stated_dir = our_dir if locked_target else None
    deal_dir = (deal_fields.get('our_direction') or None) if locked_target else None
    direction_same = (not locked_target) or stated_dir is None or stated_dir == deal_dir
    amend_volume_speech = _amends_deal_volume(raw_ln) and not new_inquiry_speech
    if locked_target and amend_volume_speech and deal_hit is None:
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_DEAL_TARGET'})
        gate_reasons.append('DEAL_LOCKED')
        if rep is not None:
            rep.gate('DEAL_LOCKED')
        return
    identity_same = bool(bond_same and price_same and direction_same)
    # 我方在已成交券上发一句完整的新报价：本句点名券码/券名 + 显式方向词 + 价格，且价格或方向与原成交不同。
    # 这是重新发起询价（「<券> <价> bid/ofr」就是询价），不是裸价格补丁：新价记在新询价编号上，
    # 原成交的债券、价格、方向、量都不动。有改口用语、引用这笔成交、或已声明要改成交时不走这里。
    explicit_new_quote_after_lock = bool(
        locked_target
        and is_sent
        and bond_same
        and not identity_same
        and (new_code or new_name or explicit_ancs)
        and (yield_pct is not None or net_price is not None or full_price is not None)
        and _EXPLICIT_QUOTE_DIR_RE.search(ln)
        and not amend_volume_speech
        and not _DEAL_AMEND_ARM_RE.search(ln)
        and not (
            deal_hit is not None
            and (
                reply_deal is deal_hit
                or state.get('pending_deal_amend_id') == deal_hit.get('deal_id')
            )
        )
    )
    # 开新量：继续出/继续要等动作；或券/价/方向已经不同，且这句话带了量；或我方完整新报价。裸「95」不是新成交。
    new_order_after_lock = bool(
        locked_target
        and (
            new_inquiry_speech
            or (not bond_same)
            or (
                not identity_same
                and volume_wan is not None
            )
            or explicit_new_quote_after_lock
        )
    )
    # 本方以成交价报卖不是先前买单的改价，不能把原卖盘议价翻成买盘。
    sell_as_new = sale and is_sent and target_inq and target_inq['fields'].get('our_direction') == 'bid'
    force_reopen = bool(independent or same_msg_multi_leg or new_order_after_lock or sell_as_new)

    if locked_target and not force_reopen:
        exercise_flag = _deal_exercise_flag(ln)
        cp_name = _extract_deal_counterparty(ln)
        amendable = bool(volume_wan is not None or settlement_raw or exercise_flag or cp_name)
        # 只补本方户名时写询价户名，不改成交量价（如 R170「西藏111」）。
        if (
            bond_same
            and price_same
            and is_sent
            and account_raw
            and not amendable
            and yield_pct is None
            and net_price is None
            and full_price is None
        ):
            before_acc = copy.deepcopy(target_inq['fields'])
            target_inq['fields']['our_account_raw'] = account_raw
            target_inq['version'] += 1
            target_inq['updated_message_id'] = mid
            _record_amendment(
                state,
                amendment_results,
                target_type='inquiry',
                entity=target_inq,
                before_fields=before_acc,
                after_fields=target_inq['fields'],
                attribution_level=attr_level,
                raw_tokens={'our_account_raw': (account_raw, None)},
                message_id=mid,
            )
            current_items.append(copy.deepcopy(target_inq))
            target_inquiry_ids.append(target_inq['inquiry_id'])
            _link_message_entity(state, mid, target_inq['inquiry_id'])
            if seg_rec is not None:
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                seg_rec.target_refs.append(target_inq['inquiry_id'])
                seg_rec.written_fields.append('our_account_raw')
            if 'SUPPLEMENT' not in intents:
                intents.append('SUPPLEMENT')
            attribution_records.append((attr_level, attr_reason))
            return
        amend_authorized = bool(
            amend_volume_speech
            or (
                deal_hit is not None
                and (
                    reply_deal is deal_hit
                    or state.get('pending_deal_amend_id') == deal_hit.get('deal_id')
                )
            )
        )
        if (identity_same and deal_hit is not None and amendable and amend_authorized
                and not new_inquiry_speech and not _NON_DEAL_CHANGE.search(raw_ln)):
            if volume_wan is not None and (
                not _valid_trade_size(volume_wan) or re.search(r'(?<![\d.])-\s*\d+', ln)
            ):
                issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
                return
            amended = _apply_deal_amendment(
                state,
                deal_hit,
                message,
                amendment_results,
                volume_wan=volume_wan,
                volume_parts_wan=size_parts,
                settlement_raw=settlement_raw,
                exercise_flag=exercise_flag,
                counterparty_name=cp_name,
                attribution_level=attr_level,
            )
            if amended:
                current_items.append(copy.deepcopy(deal_hit))
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(deal_hit))
                _link_message_entity(state, mid, deal_hit['deal_id'])
                if seg_rec is not None:
                    seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                    seg_rec.target_refs.append(deal_hit['deal_id'])
                    seg_rec.written_fields.extend([
                        k for k in ('volume_wan', 'settlement_raw', 'counterparty_name', 'exercise_flag')
                        if (deal_hit.get('fields') or {}).get(k) is not None
                    ])
                if 'DEAL_AMEND' not in intents:
                    intents.append('DEAL_AMEND')
                attribution_records.append((
                    attr_level,
                    f"同券同价同方向改成交 {deal_hit['deal_id']}，不改债券、价格和交易方向",
                ))
                return
        if yield_pct is not None or net_price is not None or full_price is not None or volume_wan is not None or settlement_raw or account_raw:
            gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.gate('DEAL_LOCKED')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append((
                'DEAL_LOCKED',
                f"目标询价 {target_inq['inquiry_id']} 已成交。价格或债券不同，不能修改成交，也不能回写询价量价",
            ))
            return
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return

    if target_inq is not None and not force_reopen:
        # 我方带成交用语（量可以给你 / 2.71 给你 …）隐含的方向与我方已明确方向矛盾：不拍板、不翻转、不写槽，记 OUR_DIRECTION_CONFLICT
        if is_sent and has_take_confirm:
            tf0 = target_inq.get('fields') or {}
            take_implied = _our_deal_word_direction(ln)
            take_dir_explicit = bool(
                tf0.get('our_direction') in ('bid', 'ofr')
                and tf0.get('our_direction_source') != 'default_bid'
                and (target_inq.get('created_by_our') or tf0.get('yield_pct') is not None or tf0.get('volume_wan') is not None)
            )
            if take_implied and take_dir_explicit and tf0.get('our_direction') != take_implied:
                _flag_our_direction_conflict(
                    issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep,
                    mid=mid, inq=target_inq, our_direction=tf0.get('our_direction'), implied=take_implied, ln=ln, lvl=attr_level, state=state,
                )
                return
        # 更新既有活跃询价（R6 铁律1/2/3：发言方单侧写槽隔离）
        before_f = copy.deepcopy(target_inq['fields'])
        f = target_inq['fields']
        if selected_lot:
            target_inq['selected_quote_lot'] = selected_lot['selection']
            f['counter_volume_wan'] = selected_lot['volume_wan']
            f['exercise_flag'] = selected_lot.get('exercise_flag')
            f.update(counter_yield_pct=yield_pct, counter_net_price=net_price, counter_full_price=full_price,
                     counter_price_form=price_form_detected)
        if volume_wan is not None:
            if (_RELAYED_SIZE.match(ln.strip())
                    or re.search(r'(?:只(?:要|收|买|出|给|拿)|仅(?:要|收|买|出|给|拿)|最多|上限)\s*\d', ln)):
                target_inq['limited_size_offer'] = 'our' if is_sent else 'counter'
            else:
                target_inq.pop('limited_size_offer', None)
        if (f.get('our_direction_source') == 'default_bid' and not f.get('filled_volume_wan')
                and not (CONDITIONAL_RE.search(ln) or ACK_CTX_NEGATION_RE.search(ln))):
            supported = our_dir or (_our_deal_word_direction(ln) if is_sent and has_take_confirm else None)
            if supported in ('bid', 'ofr'):
                f['our_direction'] = supported
                f.pop('our_direction_source', None)
        if eff_code and not f.get('bond_code'):
            f['bond_code'] = eff_code
            f['market'] = eff_mkt
        if eff_name and not f.get('bond_name'):
            f['bond_name'] = eff_name
        if '行权' in ln and not f.get('exercise_flag'):
            f['exercise_flag'] = '行权'
        elif '到期' in ln and not f.get('exercise_flag'):
            f['exercise_flag'] = '到期'

        is_partial_confirm = False
        raw_tok_map: dict[str, tuple[str | None, str | None]] = {}
        stated_price = any(p is not None for p in prices)
        if (volume_wan is not None and stated_price and not (dual_broker_m or you_side_m)
                and not (_is_trial_price(ln) or QUESTION_MARKER_RE.search(ln) or CONDITIONAL_RE.search(ln))):
            state['sources'][mid].setdefault('priced_size_ids', []).append(target_inq['inquiry_id'])
        cash_offer = net_price is not None or full_price is not None or any(
            f.get(k) is not None for k in ('net_price', 'full_price', 'counter_net_price', 'counter_full_price')
        )
        if cash_offer and stated_price and not (dual_broker_m or you_side_m):
            # 本轮给了新价格，按本轮价型整体替换该侧旧提议。只补量时保留原价。
            prefix = '' if is_sent else 'counter_'
            for key, value in zip(_OFFER_PRICE_KEYS, prices):
                if value is None and f.get(prefix + key) is not None:
                    f[prefix + key] = None
            if not is_sent and yield_pct is None:
                target_inq['firm_counter_yield_pct'] = None
        elif cash_offer and not stated_price and (partial_take or has_take_confirm or has_done_tail):
            _align_accepted_price(f, from_counter=is_sent)
        if is_sent:
            if our_dir:
                f['our_direction'] = our_dir
                f.pop('our_direction_source', None)
            if counter_override_y is not None:
                f['counter_yield_pct'] = counter_override_y
                raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
            if partial_take:
                is_partial_confirm = True
                if not cash_offer and yield_pct is None and f.get('counter_yield_pct') is not None:
                    f['yield_pct'] = f['counter_yield_pct']
                elif not stated_price and not referenced and not issues and not gate_reasons:
                    accepted = _take_size_from_mention(state, line_message, target_anc, target_inq, raw_ln, volume_wan)
                    if accepted is not None:
                        f.update(our_direction='bid', our_direction_source='action', yield_pct=accepted,
                                 our_price_form='收益率', price_notation='ABSOLUTE',
                                 price_reference_message_id=target_anc['mention_source'])
            if yield_pct is not None:
                f.pop('price_reference_message_id', None)
                f['yield_pct'] = yield_pct
                f['our_price_form'] = '收益率'
                f['price_notation'] = price_notation or f.get('price_notation') or 'ABSOLUTE'
                f['raw_price_token'] = raw_price_token
                raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
            if net_price is not None:
                f.pop('price_reference_message_id', None)
                f['net_price'] = net_price
                f['our_price_form'] = '净价'
                if yield_pct is None:
                    f['price_notation'] = 'NET_PRICE'
                    f['raw_price_token'] = raw_price_token
                raw_tok_map['net_price'] = (raw_price_token, 'NET_PRICE')
            if full_price is not None:
                f.pop('price_reference_message_id', None)
                f['full_price'] = full_price
                f['our_price_form'] = '全价'
                if yield_pct is None:
                    f['price_notation'] = 'FULL_PRICE'
                    f['raw_price_token'] = raw_price_token
            if volume_wan is not None:
                f['volume_wan'] = volume_wan
                f.pop('invalid_volume', None)
                _set_size_parts(f, size_parts)
                f['remaining_volume_wan'] = max(0.0, volume_wan - (f.get('filled_volume_wan') or 0.0))
                target_inq['last_vol_proposer'] = 'our'
                raw_tok_map['volume_wan'] = (raw_vol_token, None)
            if settlement_raw:
                f['settlement_raw'] = settlement_raw
                enrich_delivery_date_fields(f, message.get('message_time'))
                raw_tok_map['settlement_raw'] = (settlement_raw, None)
            if account_raw:
                f['our_account_raw'] = account_raw
                raw_tok_map['our_account_raw'] = (account_raw, None)
            if yield_pct is not None or volume_wan is not None or net_price is not None or full_price is not None:
                target_inq['last_proposer'] = 'our'
                target_inq.pop('has_pending_ask', None)
            target_inq['our_participated'] = True
            if line_has_pending_ask or AVAILABILITY_ASK_RE.search(seg_text_base):
                target_inq['has_pending_ask'] = True
        else:
            # R6 铁律 1/2/3：对手方发言严格只写 counter_*（唯独 dual_broker_m "Ofr好到X，你Bid Y" 按代词分槽）
            if dual_broker_m:
                if counter_override_y is not None:
                    f['counter_yield_pct'] = counter_override_y
                    target_inq['firm_counter_yield_pct'] = counter_override_y
                    raw_tok_map['counter_yield_pct'] = (str(counter_override_y), 'ABSOLUTE')
                if yield_pct is not None:
                    f['yield_pct'] = yield_pct
                target_inq['last_proposer'] = 'counter'
                target_inq.pop('has_pending_ask', None)
            elif you_side_m is not None:
                # S4：「你Bid X」只写我方价，对手价量由同消息盘口按 K3 写入（不在这里动）。方向与在谈询价矛盾时不写。
                if f.get('our_direction') in (None, our_dir):
                    if f.get('our_direction') is None:
                        f['our_direction'] = our_dir
                    f['yield_pct'] = yield_pct
                    f['our_price_form'] = '收益率'
                    raw_tok_map['yield_pct'] = (raw_price_token, price_notation)
                target_inq['last_proposer'] = 'counter'
                target_inq.pop('has_pending_ask', None)
            else:
                is_trial = _is_trial_price(ln)
                # 双边盘本身不确定方向。对手随后明确报价，且与原盘同券同侧同价时再补齐。
                if ((not before_f.get('our_direction') or before_f.get('our_direction_source') == 'default_bid')
                        and our_dir in ('bid', 'ofr') and yield_pct is not None
                        and not is_trial and not issues and not gate_reasons and same_message_quote is None
                        and not (QUESTION_MARKER_RE.search(raw_ln) or CONDITIONAL_RE.search(raw_ln)
                                 or ACK_CTX_NEGATION_RE.search(raw_ln))):
                    book = _counter_book_leg_for_reply(
                        state, line_message, target_inq, speaker_side, yield_pct,
                        named=bool(new_code or new_name or explicit_ancs), refs=refs,
                    )
                    if book is not None:
                        f['our_direction'] = our_dir
                        f['our_direction_source'] = 'counter_quote'
                        book_size = book.get(speaker_side + '_volume_wan')
                        if volume_wan is None and f.get('counter_volume_wan') is None and book_size:
                            f['counter_volume_wan'] = book_size
                            target_inq['last_vol_proposer'] = 'counter'
                if yield_pct is not None:
                    f['counter_yield_pct'] = yield_pct
                    f['counter_price_form'] = '收益率'
                    if digit_tokens and reaffirmed:
                        state['sources'][mid].update(
                            reaffirmed_inquiry_id=target_inq['inquiry_id'], dialog_signature=_dialog_signature(message))
                    raw_tok_map['counter_yield_pct'] = (raw_price_token, price_notation)
                    if not is_trial:
                        target_inq['firm_counter_yield_pct'] = yield_pct
                if net_price is not None:
                    f['counter_net_price'] = net_price
                    f['counter_price_form'] = '净价'
                    raw_tok_map['counter_net_price'] = (raw_price_token, 'NET_PRICE')
                if full_price is not None:
                    f['counter_full_price'] = full_price
                    f['counter_price_form'] = '全价'
                    raw_tok_map['counter_full_price'] = (raw_price_token, 'FULL_PRICE')
                if volume_wan is not None:
                    f['counter_volume_wan'] = volume_wan
                    _set_size_parts(f, size_parts, 'counter_')
                    target_inq['last_vol_proposer'] = 'counter'
                    raw_tok_map['counter_volume_wan'] = (raw_vol_token, None)
                    # P1-02: 对手明确说「能出 3k」等出券报量时，确保本方方向为 bid（若原方向未定或默认），并只更新 ofr_volume_wan=3000 不编造对手收益率
                    if (re.search(r'(?:能|可|可以|还)?出', ln)
                            and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln) or QUESTION_MARKER_RE.search(ln))
                            and (f.get('our_direction') in (None, '') or f.get('our_direction_source') == 'default_bid')):
                        f['our_direction'] = 'bid'
                        f.pop('our_direction_source', None)
                    # 对手已有价时保留。仅补量承接的价格属于议价，不能升级成明确的对手实盘。
                    if not stated_price and not referenced and not issues and not gate_reasons and volume_wan > 0:
                        carry = _price_for_counter_size(state, message, target_inq, before_f, raw_vol_token)
                        if carry is None and _counter_accepts_quoted_size(state, line_message, target_inq, before_f, volume_wan):
                            carry = before_f['yield_pct']
                        if carry is not None:
                            f['counter_yield_pct'] = carry
                            f['counter_price_form'] = '收益率'
                            target_inq['counter_price_basis'] = {
                                'field':'yield_pct','source_message_id':target_inq.get('updated_message_id'),
                                'source_version':target_inq.get('version'), 'amount_reply_id':mid,
                            }
                        elif (not any(f.get('counter_' + key) is not None for key in _OFFER_PRICE_KEYS)
                              and f.get('yield_pct') is not None and re.search(r'给|可以|能出', ln)
                              and not (target_inq.get('has_pending_ask') and re.search(r'能出', ln))
                              and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln))):
                            f['counter_yield_pct'] = f['yield_pct']
                            f['counter_price_form'] = '收益率'
                            if _num_close(before_f.get('volume_wan'),volume_wan):
                                target_inq['firm_counter_yield_pct'] = f['yield_pct']
                        elif (message.get('conversation_type') != 'group'
                              and raw_vol_token
                              and before_f.get('our_direction') == 'bid'
                              and before_f.get('our_direction_source') != 'default_bid'
                              and before_f.get('yield_pct') is not None
                              and before_f.get('net_price') is None and before_f.get('full_price') is None
                              and target_inq.get('last_proposer') == 'our'
                              and target_inq.get('has_pending_ask') is True
                              and not (_AMEND_REFUSAL.search(ln) or CONDITIONAL_RE.search(ln)
                                       or ACK_CTX_NEGATION_RE.search(ln) or QUESTION_MARKER_RE.search(ln))
                              and re.fullmatch(
                                  r'(?:可以|能)?给(?:你|您)?\s*' + re.escape(raw_vol_token) + r'[吧了呀哈~～!！。]*',
                                  _strip_confirm_decor(_ack_core(ln)), re.I)
                              and _same_recent_dialog(
                                  (state.get('sources') or {}).get(target_inq.get('updated_message_id')) or {}, message)):
                            f['counter_yield_pct'] = before_f['yield_pct']
                            f['counter_price_form'] = '收益率'
                            target_inq['counter_price_basis'] = {
                                'field': 'yield_pct', 'source_message_id': target_inq.get('updated_message_id'),
                                'source_version': target_inq.get('version'), 'amount_reply_id': mid,
                            }
                if (yield_pct is not None and not is_trial) or volume_wan is not None or net_price is not None or full_price is not None:
                    target_inq['last_proposer'] = 'counter'
                    target_inq.pop('has_pending_ask', None)
            if not target_inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                target_inq['counterparty_sender_id'] = line_message.get('sender_id')
            if settlement_raw:
                f['settlement_raw'] = settlement_raw
                enrich_delivery_date_fields(f, message.get('message_time'))

        if availability:
            f['our_direction'] = our_dir
            f['our_direction_source'] = 'priced_availability'
            target_inq['has_pending_ask'] = True
        if has_take_confirm:
            target_inq['status'] = 'matched'
            if not cash_offer and f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
                f['yield_pct'] = f['counter_yield_pct']
            if f.get('volume_wan') is None and f.get('counter_volume_wan') is not None:
                f['volume_wan'] = f['counter_volume_wan']
                f['remaining_volume_wan'] = f['volume_wan']
        elif is_partial_confirm:
            # 若我方点量不超过对手盘口量则进入待成交 matched，超过对手盘口量（如 R215 要5000 > 对手3000）则保持 negotiating
            c_vol = f.get('counter_volume_wan')
            o_vol = f.get('volume_wan')
            if c_vol is not None and o_vol is not None and o_vol > c_vol:
                target_inq['status'] = 'negotiating'
            elif (any(f.get(k) is not None for k in _OFFER_PRICE_KEYS)
                  and all(f.get('counter_' + k) == f.get(k) for k in _OFFER_PRICE_KEYS)):
                target_inq['status'] = 'matched'
        elif has_done_tail and f.get('our_direction_source') != 'default_bid':
            target_inq['status'] = 'matched'
        elif target_inq['status'] == 'inquiring' and not is_sent and (yield_pct is not None or volume_wan is not None):
            target_inq['status'] = 'negotiating'

        _enrich_inquiry_bid_ofr_highlight(target_inq)
        changed = (f != before_f) or has_done_tail or has_take_confirm
        if changed:
            target_inq['version'] += 1
            target_inq['updated_message_id'] = mid
            target_inq['updated_turn_seq'] = state.get('turn_seq', 0)
            target_inq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time')) or target_inq.get('updated_epoch_hours')
            if mid not in target_inq['source_message_ids']:
                target_inq['source_message_ids'].append(mid)
            _record_amendment(
                state,
                amendment_results,
                target_type='inquiry',
                entity=target_inq,
                before_fields=before_f,
                after_fields=f,
                attribution_level=attr_level,
                raw_tokens=raw_tok_map,
                message_id=mid,
            )

        if has_done_tail and f.get('our_direction_source') != 'default_bid' and deal_results is not None and not deal_results:
            _emit_oral_done_deal(
                state,
                target_inq,
                target_anc,
                line_message,
                deal_results,
                current_items,
                raw_ln,
                explicit_volume_wan=volume_wan,
                proposal=before_f,
            )
        else:
            _set_focus(state, target_inq['inquiry_id'])

        _upsert_bond_anchor(
            state,
            bond_code=f.get('bond_code'),
            market=f.get('market'),
            bond_name=f.get('bond_name'),
            last_yield_pct=yield_pct or counter_override_y,
            net_price=f.get('net_price'),
            full_price=f.get('full_price'),
            inquiry_id=target_inq['inquiry_id'],
            message_id=mid,
        )
        current_items.append(copy.deepcopy(target_inq))
        target_inquiry_ids.append(target_inq['inquiry_id'])
        _link_message_entity(state, mid, target_inq['inquiry_id'])
        attribution_records.append((attr_level, attr_reason))

        if seg_rec is not None:
            seg_rec.target_refs.append(target_inq['inquiry_id'])
            diff_keys = [k for k in f if f.get(k) != before_f.get(k)]
            seg_rec.written_fields.extend(diff_keys)
            seg_rec.last_proposer = target_inq.get('last_proposer')
            if has_done_tail or has_take_confirm:
                seg_rec.speech_act = 'PURE_CONFIRM'
            elif is_partial_confirm:
                seg_rec.speech_act = 'PARTIAL_CONFIRM'
            elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
            else:
                seg_rec.speech_act = 'QUOTE_PROPOSE'

        if has_done_tail or has_take_confirm:
            tag = 'MATCH_CONFIRM'
        elif account_raw or (settlement_raw and yield_pct is None and volume_wan is None):
            tag = 'SUPPLEMENT'
        elif is_sent:
            tag = 'MODIFY' if (before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None) else 'NEW_INQUIRY'
        else:
            tag = 'COUNTER_QUOTE'
        if tag not in intents:
            intents.append(tag)
    else:
        # 情况 C：开启一笔新询价单（R3 第4条 + K1/K2/K4 边界）
        if independent and target_inq and not same_message_anchor:
            old = target_inq['fields']
            if not our_dir and (referenced or re.search('同券|同一只',raw_ln)):
                our_dir = old.get('our_direction') if old.get('our_direction_source')!='default_bid' else None
            # 明确另报只继承已唯一定位的券身份，不沿用此前的报价编号、另一侧量价或产品户。
            if target_anc:
                target_anc = {k:target_anc.get(k) for k in ('bond_code','market','bond_name','tenor_raw')}
        anchor_qid = (target_anc or {}).get('last_quote_id')
        closed_quote = bool(anchor_qid and anchor_qid in _closed_quote_ids(state))
        # 对手名称只能补充已定位的业务。单独行权说明还可承接本日有效盘口。
        if not (has_inquiry_slot or new_inquiry_speech or has_take_confirm
                or (deal_ex_flag and anchor_qid and not closed_quote
                    and _can_supplement_exercise(state, line_message, anchor_qid))):
            gate_reasons.append('HOLD_CHAT')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', '仅有成交辅助信息，未找到可补充的成交'))
            return
        if not eff_code and not eff_name and target_inq is not None and new_inquiry_speech:
            tf_reopen = target_inq.get('fields') or {}
            eff_code = tf_reopen.get('bond_code')
            eff_name = tf_reopen.get('bond_name')
            eff_mkt = tf_reopen.get('market')
        if not eff_code and not eff_name and not is_standalone_trade_tuple:
            if 'CHAT' not in intents:
                intents.append('CHAT')
            return
        if not eff_code and not eff_name and is_standalone_trade_tuple:
            attr_level = 'NEW_ENTITY'
            attr_reason = '直接提取现券报价/交割要素（待绑定具体现券）'
        # 新挂单可以沿用券标识，不能绑定已经结案的旧档。
        if closed_quote and has_done_tail and not new_inquiry_speech and all(
            value is None for value in (yield_pct, net_price, full_price, volume_wan)
        ):
            # 口头复诵没有新的价格和数量，不能从已结案报价生成空询价或另一张成交。
            gate_reasons.append('DEAL_LOCKED')
            intents.append('ACK')
            return
        inq_id = _alloc_id(state, 'inquiry', 'si')
        rel_qids = [anchor_qid] if anchor_qid and not closed_quote else []
        anc_book_src = None if closed_quote else (target_anc or {}).get('book_source')
        inferred_anc_dir = None
        if target_anc and anc_book_src == 'received':
            aq_side = target_anc.get('quote_side')
            if aq_side == 'ofr':
                inferred_anc_dir = 'bid'
            elif aq_side == 'bid':
                inferred_anc_dir = 'ofr'
        eff_dir = our_dir or (tranche and tranche['fields'].get('our_direction')) or inferred_anc_dir
        eff_opp_y_key = ('ofr_yield_pct' if eff_dir == 'bid' else 'bid_yield_pct') if eff_dir in ('bid', 'ofr') else None
        eff_opp_v_key = ('ofr_volume_wan' if eff_dir == 'bid' else 'bid_volume_wan') if eff_dir in ('bid', 'ofr') else None
        is_same_msg_take = bool(
            is_sent
            and same_message_anchor is not None
            and yield_pct is None
            and re.search(r'可以点|点吧|点了|点|要了|收了|给我|给你', ln)
        )
        is_bare_na_on_quote = bool(is_sent and _strip_confirm_decor(ln) == '拿' and yield_pct is None and volume_wan is None)

        if is_sent:
            if yield_pct is not None or selected_lot:
                eff_our_y = yield_pct
            elif tranche:
                eff_our_y = tranche['fields'].get('yield_pct')
            elif counter_override_y is not None:
                eff_our_y = None
            elif is_bare_na_on_quote and target_anc and target_anc.get('bid_yield_pct') is not None and target_anc.get('ofr_yield_pct') is not None:
                eff_our_y = target_anc['bid_yield_pct']
            elif is_same_msg_take or has_take_confirm:
                eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
                if eff_our_y is None and is_same_msg_take:
                    eff_our_y = _mention_price(state, target_anc, eff_dir)
            elif volume_wan is not None and re.search(r'可以|也行|没问题', ln) and target_anc is not None:
                eff_our_y = _anchor_reference_yield(target_anc, eff_dir)
            else:
                eff_our_y = None

            # R3 第4条 / K1：我方结构化行情+非标准短语有明确价格时只更新我方量价方向，绝不更新对手方价量；
            # 仅当无新报价的纯拍板（如 R4 "3k 可以点"）或锚点来自对手方发来的盘口（anc_book_src == 'received'）时承接锚点价。
            eff_our_v = volume_wan if volume_wan is not None else (
                ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None)
                if (is_same_msg_take or (has_take_confirm and anc_book_src == 'received'))
                else None
            )
            if counter_override_y is not None:
                eff_counter_y = counter_override_y
            elif is_same_msg_take or anc_book_src == 'received':
                eff_counter_y = (target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None
            else:
                eff_counter_y = None

            if is_same_msg_take and not sent_reference:
                eff_counter_v = ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None) or eff_our_v
            elif anc_book_src == 'received':
                # S1 / K3：承接对手盘口时价量同侧一起取（我方光秃秃一个「拿」也一样，如 R136 25石交02 ofr 1.79/7000）
                eff_counter_v = (target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None
            else:
                eff_counter_v = None
        else:
            # 对手方发起询价/定向报价（如 R34 "行情+2.26 给你 2k"、R42 "行情+给你 2k"、S14 "Ofr好到1.75，你Bid1.82"）
            # S4：单独「你Bid/你Ofr + 价」写我方价，对手价量按 K3 取同消息盘口对侧（R177：我方 bid 2.64，对手 ofr 2.60/4500）
            eff_our_y = yield_pct if (dual_broker_m or you_side_m is not None) else None
            eff_our_v = None
            if you_side_m is not None:
                eff_counter_y = (target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None
            else:
                eff_counter_y = (
                    counter_override_y
                    if counter_override_y is not None
                    else (yield_pct if yield_pct is not None else ((target_anc or {}).get(eff_opp_y_key) if eff_opp_y_key else None))
                )
            eff_counter_v = (
                volume_wan
                if volume_wan is not None
                else ((target_anc or {}).get(eff_opp_v_key) if eff_opp_v_key else None)
            )

        our_p_form = price_form_detected if (is_sent and price_form_detected) else '收益率'
        if not is_sent and price_form_detected:
            cnt_p_form = price_form_detected
            cnt_net_p = net_price if price_form_detected == '净价' else None
            cnt_full_p = full_price if price_form_detected == '全价' else None
        elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('full_price') is not None:
            cnt_p_form = '全价'
            cnt_net_p = None
            cnt_full_p = target_anc['full_price']
        elif is_sent and anc_book_src == 'received' and eff_counter_y is None and (target_anc or {}).get('net_price') is not None:
            cnt_p_form = '净价'
            cnt_net_p = target_anc['net_price']
            cnt_full_p = None
        else:
            cnt_p_form = '收益率'
            cnt_net_p = None
            cnt_full_p = None

        mentioned = _mentioned_terms(state, target_anc) if is_sent and (target_anc or {}).get('mention_source') else None
        mention_size = None
        if (mentioned and not (issues or referenced or selected_lot or has_take_confirm or has_done_tail
                               or availability or tranche or line_had_conditional_stripped)
                and eff_our_v is None and eff_counter_y is None and eff_counter_v is None):
            mention_size = _priced_mention_volume(state, message, target_anc, mentioned, eff_dir, yield_pct)
            if mention_size is not None:
                eff_our_v = mention_size
        inq = {
            'inquiry_id': inq_id,
            'business_quote_id': 'sqi-' + inq_id.split('-', 1)[1],
            'related_quote_ids': rel_qids,
            'version': 1,
            'status': 'matched' if (has_done_tail or has_take_confirm) else ('inquiring' if is_sent else 'negotiating'),
            'created_by_our': is_sent,
            'our_participated': is_sent,
            'business_date': _business_date(message) if _business_date(message) != '1970-01-01' else state.get('business_date', '1970-01-01'),
            'created_message_id': mid,
            'updated_message_id': mid,
            'updated_turn_seq': state.get('turn_seq', 0),
            'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
            'source_message_ids': [mid],
            'counterparty_sender_id': message.get('sender_id') if not is_sent else None,
            'last_proposer': 'our' if is_sent else 'counter',
            'last_vol_proposer': ('our' if eff_our_v is not None else ('counter' if eff_counter_v is not None else None)),
            'firm_counter_yield_pct': eff_counter_y,
            'fields': {
                'bond_code': eff_code,
                'market': eff_mkt,
                'bond_name': eff_name,
                'tenor_raw': (target_anc or {}).get('tenor_raw'),
                'our_direction': eff_dir,
                'yield_pct': eff_our_y,
                'counter_yield_pct': eff_counter_y,
                'volume_wan': eff_our_v,
                'counter_volume_wan': eff_counter_v,
                'filled_volume_wan': 0.0,
                'remaining_volume_wan': eff_our_v,
                'net_price': net_price if is_sent else None,
                'full_price': full_price if is_sent else None,
                'counter_net_price': cnt_net_p,
                'counter_full_price': cnt_full_p,
                'our_price_form': our_p_form,
                'counter_price_form': cnt_p_form,
                'exercise_flag': '行权' if '行权' in ln else ('到期' if '到期' in ln else (mentioned or target_anc or {}).get('exercise_flag')),
                'settlement_raw': settlement_raw,
                'our_account_raw': account_raw,
                'account_allocations': [],
                'counterparty_institution_raw': message.get('counterparty_name'),
                'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                'broker_raw': None,
                'price_notation': price_notation or 'ABSOLUTE',
                'raw_price_token': raw_price_token,
                'anchor_yield_pct': anchor_ref_y or eff_counter_y or eff_our_y,
            },
        }
        if mention_size is not None:
            inq['bond_info_source_id'] = target_anc['mention_source']
        if availability:
            inq['fields']['our_direction_source'] = 'priced_availability'
            inq['has_pending_ask'] = True
        if selected_lot:
            inq['selected_quote_lot'] = selected_lot['selection']
        if invalid_size:
            inq['fields']['invalid_volume'] = True
        if len(size_parts) > 1:
            _set_size_parts(inq['fields'], size_parts, '' if is_sent else 'counter_')
        if line_has_pending_ask or (is_sent and AVAILABILITY_ASK_RE.search(seg_text_base)):
            inq['has_pending_ask'] = True
        enrich_delivery_date_fields(inq['fields'], message.get('message_time'))
        # 行情快照只供展示。与原档解绑不应擦掉可追溯的历史盘口。
        if not closed_quote:
            _stamp_counter_market_from_anchor(state, inq, target_anc)
        if not is_sent and not referenced and closed_quote:
            _renewed_counter_price(state, line_message, ln, inq, anchor_qid)
        if is_sent and (eff_code or eff_name):
            linked_fid = _link_inquiry_to_fuzzy_if_candidate(state, inq, _bond_key(eff_code, eff_name))
            if linked_fid and target_fuzzy_inquiry_ids is not None and linked_fid not in target_fuzzy_inquiry_ids:
                target_fuzzy_inquiry_ids.append(linked_fid)
        _enrich_inquiry_bid_ofr_highlight(inq)
        if digit_tokens and pending_unanchored_tok:
            inq['pending_shorthand_token'] = pending_unanchored_tok
        state['inquiries'].append(inq)
        can_instant_oral_deal = bool(
            has_done_tail
            and deal_results is not None
            and not deal_results
            and (eff_code or eff_name)
            and (eff_our_y is not None or eff_counter_y is not None or net_price is not None or full_price is not None)
            and (eff_our_v is not None or eff_counter_v is not None)
        )
        if can_instant_oral_deal:
            _emit_oral_done_deal(state, inq, target_anc, message, deal_results, current_items, raw_ln, explicit_volume_wan=volume_wan)
        else:
            if has_done_tail and not can_instant_oral_deal:
                inq['status'] = 'inquiring' if is_sent else 'negotiating'
            _set_focus(state, inq_id)
        current_items.append(copy.deepcopy(inq))
        target_inquiry_ids.append(inq_id)
        if rel_qids:
            target_quote_ids.extend(rel_qids)
        _link_message_entity(state, mid, inq_id)
        if eff_code or eff_name:
            _upsert_bond_anchor(
                state,
                bond_code=eff_code,
                market=eff_mkt,
                bond_name=eff_name,
                last_yield_pct=eff_our_y or eff_counter_y,
                net_price=net_price,
                full_price=full_price,
                inquiry_id=inq_id,
                message_id=mid,
            )
        if seg_rec is not None:
            seg_rec.target_refs.append(inq_id)
            seg_rec.speech_act = 'PURE_CONFIRM' if (has_done_tail or has_take_confirm) else 'QUOTE_PROPOSE'
            seg_rec.written_fields.extend([
                k for k in ('bond_code', 'bond_name', 'our_direction', 'yield_pct', 'counter_yield_pct', 'volume_wan', 'counter_volume_wan', 'settlement_raw', 'our_account_raw')
                if inq['fields'].get(k) is not None
            ])
            seg_rec.last_proposer = inq.get('last_proposer')
        attribution_records.append((attr_level, attr_reason))
        tag = 'MATCH_CONFIRM' if (has_done_tail or has_take_confirm) else ('NEW_INQUIRY' if is_sent else 'COUNTER_QUOTE')
        if tag not in intents:
            intents.append(tag)


def _process_utterance_text(
    state: dict,
    text: str,
    message: dict,
    *,
    quote_results: list[dict],
    amendment_results: list[dict],
    deal_results: list[dict] | None = None,
    fuzzy_results: list[dict] | None = None,
    current_items: list[dict],
    shorthands: list[dict],
    intents: list[str],
    issues: list[dict],
    attribution_records: list[tuple[str, str]],
    target_inquiry_ids: list[str],
    target_quote_ids: list[str],
    target_fuzzy_inquiry_ids: list[str] | None = None,
    same_message_quote: dict | None = None,
    same_message_anchor: dict | None = None,
    lot_bonds: set[str] | None = None,
    reference: dict | None = None,
    gate_reasons: list[str] | None = None,
    notices: list[dict] | None = None,
    report_ctx: _ReportCtx | None = None,
    hints: dict | None = None,
    identity_profile: dict | None = None,
) -> None:
    """解析口语询价、议价对峙、非标数字改价改量、户名分配、口头成交及撤单指令。"""
    mid = message['message_id']
    identity_profile = identity_profile or extract_identity_profile(message, state)
    base_direction = message.get('message_direction') or 'received'
    if gate_reasons is None:
        gate_reasons = []
    rep = report_ctx
    speech_act_hints: dict[str, dict] = {}
    if isinstance(hints, dict):
        for sh_item in sorted(hints.get('speech_acts') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if isinstance(sh_item, dict) and sh_item.get('segment_id'):
                speech_act_hints[str(sh_item['segment_id'])] = sh_item
    ref_bkeys = _reference_bond_keys(state, reference)
    refs = _lot_reference_ids(message, reference)
    referenced = bool(refs or (reference or {}).get('has_reference'))
    uctx = {
        'state': state,
        'text': text,
        'message': message,
        'quote_results': quote_results,
        'amendment_results': amendment_results,
        'deal_results': deal_results,
        'fuzzy_results': fuzzy_results,
        'current_items': current_items,
        'shorthands': shorthands,
        'intents': intents,
        'issues': issues,
        'attribution_records': attribution_records,
        'target_inquiry_ids': target_inquiry_ids,
        'target_quote_ids': target_quote_ids,
        'target_fuzzy_inquiry_ids': target_fuzzy_inquiry_ids,
        'same_message_quote': same_message_quote,
        'same_message_anchor': same_message_anchor,
        'lot_bonds': lot_bonds,
        'reference': reference,
        'gate_reasons': gate_reasons,
        'notices': notices,
        'rep': rep,
        'identity_profile': identity_profile,
        'mid': mid,
        'base_direction': base_direction,
        'is_sent': base_direction == 'sent',
        'speech_act_hints': speech_act_hints,
        'ref_bkeys': ref_bkeys,
        'refs': refs,
        'referenced': referenced,
    }
    if _utterance_prepare_message(uctx):
        return
    for raw_ln in uctx['raw_lines']:
        lctx = _utterance_line_prelude(uctx, raw_ln)
        if lctx is None:
            continue
        if _utterance_line_confirm(uctx, lctx):
            continue
        if _utterance_line_extract_slots(uctx, lctx):
            continue
        _utterance_line_reduce(uctx, lctx)
    if rep is not None and rep.cur is not None:
        rep.close_line()
