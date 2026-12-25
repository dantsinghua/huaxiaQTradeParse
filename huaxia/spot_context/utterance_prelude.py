"""现券上下文引擎：口语解析消息级前置预处理与逐行阶段 A（门闩/撤单/纯方向）。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACCOUNT_KEYWORDS_RE, ACK_ONLY_RE, BATCH_TAKE_RE, CONDITIONAL_RE, CONFIRM_NEGATION_GUARD_RE,
        QUESTION_MARKER_RE, _AMEND_REFUSAL, _COLLECTIVE_ACTION_RE, _COLLECTIVE_PARTIAL_RE, _DOCUMENT_OBJECT_RE,
        _DURATION_RE, _KEEP_TERM, _OFFER_PRICE_KEYS, _PRICED_AVAILABILITY, _PRODUCT_CHANGE_RE,
        _PRODUCT_LABEL_RE, _SIZE_FIELD, _TAKE_WITH_SIZE, _bare_numeric_core, _incomplete_quantity_change,
        _inquiry_matches_bond, _mask_market_trades, _mask_refused_terms, _matches_anchor, _norm_bond_name_key,
        _quantity_replacement, _strip_conditional_clauses_with_spans, _strip_confirm_decor,
        _strip_question_clauses_with_spans, amount_expression_spans, classify_bond_category,
        enrich_delivery_date_fields, infer_market, norm_spot_text, parse_single_volume, strip_broker_decor,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _alloc_id, _bond_key, _bond_mention_starts, _cancel_active_quote, _closed_quote_ids,
        _deal_for_inquiry, _deal_on_message_day, _default_quote_fields, _detect_direction,
        _ends_with_own_bot_marker, _enrich_inquiry_bid_ofr_highlight, _extract_new_bond_from_line,
        _field_anchor_key, _find_anchor_key, _inquiry_by_id, _inquiry_on_message_day, _is_focus_closed,
        _link_message_entity, _live_deals, _match_explicit_bonds_in_text, _message_epoch_hours, _num_close,
        _same_recent_dialog, _set_focus, _starts_with_own_bot_marker, _strip_own_bot_marker,
        _upsert_bond_anchor, _valid_trade_size,
    )
    from huaxia.spot_context.reference_ctx import (
        _bond_identity_keys, _bond_only_keys, _classify_speech_act, _document_request, _is_consider_request,
        _is_decor_only, _is_partial_element_ack, _is_pure_ack, _lot_is_referenced, _quantity_view,
        _recent_context_source, _reply_targets_deal, _resolve_pure_ack_with_source, _strip_emoji_tokens,
    )
    from huaxia.spot_context.inquiry_ops import (
        _immediate_offer, _indistinguishable_offer, _inquiry_lot, _priced_take_candidate, _priced_take_context,
        _priced_take_question, _record_amendment,
    )
    from huaxia.spot_context.quote_ops import (
        _active_echo_terms, _batch_take_targets, _quote_turn, _resolve_target_context, _take_quote_group,
    )
    from huaxia.spot_context.amend_ops import (
        _apply_deal_amendment, _consume_strict_deal_amend_utterance, _unique_amend_deal,
    )
    from huaxia.spot_context.deal_ops import (
        _invalid_acceptance_size, _withdraw_deal, _withdraw_matched_before_cancel,
    )
    from huaxia.spot_context.collective_ops import (
        _collective_targets, _consume_post_deal_allocation, _revise_order_term,
    )

def _utterance_hold_account(uctx: dict, account, scope='single'):
    notices = uctx['notices']
    issues = uctx['issues']
    mid = uctx['mid']
    gate_reasons = uctx['gate_reasons']
    intents = uctx['intents']
    attribution_records = uctx['attribution_records']
    """户名留在本轮待核，不能把范围不明的分配写入下一轮会话账本。"""
    if notices is not None:
        notices.append({'code': 'UNASSIGNED_ACCOUNT', 'our_account_raw': account, 'scope': scope})
    issues.append({'message_id': mid, 'code': 'UNASSIGNED_ACCOUNT'})
    gate_reasons.append('UNASSIGNED_ACCOUNT')
    intents.append('SUPPLEMENT')
    attribution_records.append(('UNRESOLVED', '本方户名归属不唯一，未写入询价和成交'))


def _utterance_reject_confirmation(
    uctx: dict,
    lctx: dict | None,
    inquiry,
    amount,
    numeric_text,
    *,
    unqualified=False,
    partial=False,
    book_limit=None,
    unpriced_done=False,
):
    state = uctx['state']
    message = uctx['message']
    mid = uctx['mid']
    refs = uctx['refs']
    referenced = uctx['referenced']
    is_sent = lctx['is_sent'] if lctx is not None else uctx['is_sent']
    issues = uctx['issues']
    gate_reasons = uctx['gate_reasons']
    rep = uctx['rep']
    intents = uctx['intents']
    attribution_records = uctx['attribution_records']
    """口头确认、带券成交尾和带量拍板都在写入之前执行同一组约束。"""
    code = None
    if unpriced_done and inquiry:
        f = inquiry['fields']
        if (f.get('our_direction') not in ('bid', 'ofr') or f.get('our_direction_source') == 'default_bid'
                or f.get('invalid_volume')):
            code = 'DEAL_TERMS_UNRESOLVED'
        # 只接受当前询价仍有效的报价来源。单独补量不能用其他档位或已撤回的报价自证。
        sources = state['sources']
        latest = sources.get(inquiry.get('updated_message_id')) or {}
        qid = f.get('counter_market_quote_id')
        market = next((q for q in reversed(state['quotes']) if q['quote_id'] == qid), None) if qid else None
        origin = (market or {}).get('fields', {}).get('echo_of_message_id')
        if (latest.get('withdrawn') or latest.get('invalid_terms') or inquiry.get('source_withdrawn')
                or (latest.get('sender_id') and message.get('sender_id')
                    and latest.get('message_direction') == message.get('message_direction')
                    and latest['sender_id'] != message['sender_id'])
                or (refs and not refs.intersection((inquiry['inquiry_id'], inquiry.get('business_quote_id'), qid)))
                or (origin and (market.get('status') != 'active' or inquiry.get('has_pending_ask')
                                or f.get('counter_market_source_message_id') != market.get('updated_message_id')
                                or inquiry.get('source_quote_version') not in (None, market.get('version'))
                                or any((sources.get(k) or {}).get('withdrawn')
                                       for k in (origin, market.get('updated_message_id')))))):
            code = 'REFERENCE_TARGET_CONFLICT'
    echo = inquiry and _active_echo_terms(state, inquiry)
    if (code is None and unpriced_done and inquiry
            and inquiry.get('last_proposer') == ('our' if is_sent else 'counter')):
        f = inquiry['fields']
        speaker, opposite = ('', 'counter_') if is_sent else ('counter_', '')
        # 最近同侧明确报了价量，双方均有可承接的提议。单报小量、转述承价和询问均不具备这一资格。
        two_offers = (inquiry['inquiry_id'] in (latest.get('priced_size_ids') or ())
                      and not inquiry.get('counter_price_basis') and not f.get('price_reference_message_id')
                      and not inquiry.get('has_pending_ask')
                      and (referenced or _recent_context_source(state, mid) is latest))
        # 方向默认值和单侧市场标记不能充当双方已经接受的价格或数量。
        if (amount is None and (f.get('our_direction') not in ('bid', 'ofr')
                               or f.get('our_direction_source') in ('default_bid', 'counter_quote'))
                and all(f.get(prefix + key) is None for prefix in ('', 'counter_')
                        for key in (*_OFFER_PRICE_KEYS, 'volume_wan'))):
            code = 'DEAL_TERMS_UNRESOLVED'
        elif not any(f.get(opposite + key) is not None for key in _OFFER_PRICE_KEYS):
            # 提议方在对方尚未出价前，不得自确认生成口头成交。
            gate_reasons.append('PROPOSER_SELF_ACK')
            intents.append('ACK')
            return True
        elif (inquiry.get('last_vol_proposer') == inquiry.get('last_proposer')
              and f.get(speaker + 'volume_wan') is not None and f.get(opposite + 'volume_wan') is not None
              and f[speaker + 'volume_wan'] < f[opposite + 'volume_wan']
              and (inquiry.get('limited_size_offer') == inquiry.get('last_proposer')
                   or (not echo and not two_offers and (amount is None or amount > f[speaker + 'volume_wan'])))):
            # 本方或对手刚提出较小数量，自己的裸确认既不能自认，也不能恢复旧的全量。
            gate_reasons.append('PROPOSER_SELF_ACK')
            intents.append('ACK')
            return True
    if echo and not partial:
        f = inquiry['fields']
        size = f.get('volume_wan')
        requested = f['counter_volume_wan']
        if ((size is not None and requested > size + 1e-6)
                or (amount is not None and amount > requested + 1e-6)):
            code = 'DEAL_VOLUME_CONFLICT'
    if _invalid_acceptance_size(numeric_text, amount):
        code = 'DEAL_VOLUME_CONFLICT'
        state['sources'][mid]['invalid_terms'] = True
    elif inquiry and unqualified and not referenced and _indistinguishable_offer(state, inquiry, is_sent=is_sent):
        code = 'AMBIGUOUS_INQUIRY_TARGET'
    elif amount is not None and not partial:
        limit = book_limit
        if inquiry:
            f = inquiry['fields']
            if limit is None:
                limit = f.get('counter_volume_wan') if is_sent else f.get('volume_wan')
        if limit is not None and amount > limit + 1e-6:
            code = 'DEAL_VOLUME_CONFLICT'
    if code is None:
        return False
    if code == 'DEAL_VOLUME_CONFLICT':
        state['sources'][mid]['invalid_terms'] = True
    issue = {'message_id': mid, 'code': code}
    if code == 'DEAL_TERMS_UNRESOLVED':
        issue['reason'] = '当前询价没有可确认的价格和数量，请核对被接受的报价'
        attribution_records.append(('UNRESOLVED', issue['reason']))
    issues.append(issue)
    gate_reasons.append(code)
    if rep is not None:
        rep.gate('NO_TARGET', speech_act='PURE_CONFIRM')
    intents.append('ACK')
    return True


def _utterance_prepare_message(uctx: dict) -> bool:
    """口语解析消息级前置预处理：引用失效检查、换量、带价问句约束、户名分配、批量拍板与共享方向头。"""
    state = uctx['state']
    text = uctx['text']
    message = uctx['message']
    quote_results = uctx['quote_results']
    amendment_results = uctx['amendment_results']
    deal_results = uctx['deal_results']
    current_items = uctx['current_items']
    intents = uctx['intents']
    issues = uctx['issues']
    attribution_records = uctx['attribution_records']
    target_inquiry_ids = uctx['target_inquiry_ids']
    target_quote_ids = uctx['target_quote_ids']
    same_message_quote = uctx['same_message_quote']
    reference = uctx['reference']
    gate_reasons = uctx['gate_reasons']
    rep = uctx['rep']
    identity_profile = uctx['identity_profile']
    mid = uctx['mid']
    is_sent = uctx['is_sent']
    ref_bkeys = uctx['ref_bkeys']
    refs = uctx['refs']
    referenced = uctx['referenced']
    s = strip_broker_decor(norm_spot_text(text)).strip()
    if not s:
        return True
    if refs or (reference or {}).get('ref_message_id'):
        present = [
            x for items in ('quotes', 'inquiries', 'deals') for x in state.get(items, [])
            if any(x.get(k) in refs for k in ('inquiry_id', 'business_quote_id', 'quote_id', 'deal_id'))
        ]
        # 快照回补已在本轮前完成。结案后仍找不到被引实体时，不能仅按同券切到新单。
        lost_reply = not present and state.get('last_closed_turn_seq') and not _reply_targets_deal(state, message)
        if (present or message.get('target_quote_id') or lost_reply or not ref_bkeys) and all(
            x.get('status') in ('cancelled', 'expired', 'superseded', 'withdrawn', 'filled') for x in present
        ):
            gate_reasons.append('NO_TARGET')
            issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
            attribution_records.append(('UNRESOLVED', '指定报价已失效或不在本会话，不切换到其他档'))
            return True

    # 剥离表情/图片占位符
    s_no_emoji = re.sub(r'\[/(?:face|pic)/[^\]]+\]', '', s).strip()
    if not s_no_emoji:
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return True

    if (not referenced and (_is_pure_ack(s_no_emoji) or re.fullmatch(
                r'(?:这笔|那笔|确认)?(?:成交|done|成了)[吧呀啦。! ]*', s_no_emoji, re.I))
            and (_recent_context_source(state, mid) or {}).get('invalid_terms')):
        issues.append({'message_id': mid, 'code': 'DEAL_TERMS_UNRESOLVED'})
        gate_reasons.append('NO_TARGET')
        state['sources'][mid]['invalid_terms'] = True
        intents.append('ACK')
        return True

    # 完整换量指令先于拒绝、撤单、收益率尾数和“再来”判定。新量绝不能反向筛选目标。
    size_input, named_anchors = _quantity_view(state, s_no_emoji) if not (quote_results or deal_results) else ('', None)
    replacement = _quantity_replacement(size_input.strip())
    if not replacement and _incomplete_quantity_change(size_input):
        gate_reasons.append('NO_TARGET')
        issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
        state['sources'][mid]['invalid_terms'] = True
        intents.append('CHAT')
        return True
    if replacement:
        match, old, value, parts = replacement
        def matches_addressed_bond(item):
            if named_anchors is None:
                return True
            if len(named_anchors) != 1:
                return False
            anchor = named_anchors[0]
            return _inquiry_matches_bond(item, anchor.get('bond_code'), anchor.get('bond_name'), anchor.get('market'))

        orders = [q for q in _active_inquiries(state)
                  if not _is_focus_closed(state, q) and _inquiry_on_message_day(state, q, message)
                  and matches_addressed_bond(q)
                  and (not referenced or _lot_is_referenced(q, refs))]
        if len(orders)>1 and old and not referenced:
            # 旧量用来校验同券档位。它本身不能把当前话题切换到另一只券。
            if named_anchors is None and len({_field_anchor_key(state,q['fields']) for q in orders})>1:
                focus = state.get('conversation_focus') or {}
                ids = focus.get('ids') if focus.get('stage')=='inquiry' else ()
                orders = [q for q in orders if q['inquiry_id'] in ids] if ids and len(ids)==1 else []
            field = 'volume_wan' if is_sent else 'counter_volume_wan'
            orders = [q for q in orders if _num_close(q['fields'].get(field),old)]
        deal = _unique_amend_deal(state, message)
        if deal and not matches_addressed_bond(deal):
            deal = None
        order = orders[0] if not deal and len(orders) == 1 else None
        key = 'volume_wan' if deal or is_sent else 'counter_volume_wan'
        base = (deal or order or {}).get('fields') or {}
        if (not value or not old or not _num_close(base.get(key), old)
                or (reference or {}).get('diverged') or message.get('conversation_type') == 'group'
                or (deal and not _valid_trade_size(value))
                or (not deal and (match['field'] or '').startswith('成交'))
                or (order and not is_sent and order.get('counterparty_sender_id') not in (None, message.get('sender_id')))):
            gate_reasons.append('DEAL_VOLUME_CONFLICT')
            issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
            state['sources'][mid]['invalid_terms'] = True
            intents.append('CHAT')
            return True
        level = 'L2_REPLY_REFERENCE' if referenced else 'L1_EXPLICIT_BOND' if named_anchors else 'L3_UNIQUE_ACTIVE'
        if deal:
            changed = _apply_deal_amendment(state, deal, message, amendment_results,
                                            volume_wan=value, volume_parts_wan=parts,
                                            attribution_level=level)
            if changed and deal_results is not None:
                deal_results.append(copy.deepcopy(deal))
            intent, target = 'DEAL_AMEND', deal['deal_id']
        else:
            changed = _revise_order_term(state, message, order, key, value, level, amendment_results,
                                         token=match['new'].strip(), parts=parts)
            intent, target = 'MODIFY' if is_sent else 'COUNTER_QUOTE', order['inquiry_id']
            _set_focus(state, target)
            target_inquiry_ids.append(target)
        _link_message_entity(state, mid, target)
        if changed:
            current_items.append(copy.deepcopy(deal or order))
        if rep is not None:
            segment = rep.open_line(s_no_emoji)
            segment.target_refs.append(target)
            segment.add_consumed(*match.span('old'), 'hold', old)
            segment.add_consumed(*match.span('new'), 'volume', value, field=key,
                                 side='our' if is_sent else 'counter')
            if changed:
                segment.written_fields.append(key)
            rep.close_line('RESOLVED')
        attribution_records.append((level, '按唯一目标核实原量，仅修改数量'))
        intents.append(intent if changed else 'CHAT')
        gate_reasons.append('QUANTITY_REPLACEMENT')
        return True

    # 价量和状态仅在异方真正答复时改变。带价问句产生的选择约束同样适用于“好”和“成交”。
    constrained = take_action = take_size = accepted_limit = None
    if (not referenced and not (quote_results or deal_results) and message.get('conversation_type') != 'group'
            and '\n' not in s_no_emoji):
        question = None if is_sent else _priced_take_question(s_no_emoji)
        if question:
            order = _priced_take_candidate(state, message, question)
            src = state['sources'][mid]
            src['priced_take_request'] = {'inquiry_id': order['inquiry_id'] if order else None,
                                          'version': order.get('version') if order else None}
            if order:
                _link_message_entity(state, mid, order['inquiry_id'])
                target_inquiry_ids.append(order['inquiry_id'])
            gate_reasons.append('QUESTION')
            intents.append('CHAT')
            attribution_records.append(('L4_PRICE_ANCHOR' if order else 'UNRESOLVED', '带价点券问句，等待本方答复'))
            return True
        last = _priced_take_context(state)
        request = last.get('priced_take_request')
        confirmation = last.get('priced_take_confirmed')
        if request or confirmation or last.get('priced_take_blocked'):
            _, action, stated_size = _classify_speech_act(s_no_emoji, is_sent)
            reply = _strip_confirm_decor(s_no_emoji)
            take_action = _TAKE_WITH_SIZE.fullmatch(reply) if is_sent else None
            plain = _is_pure_ack(s_no_emoji)
            # 先约束目标，再区分承量、改量或取消。拒绝的数量不能让下一句 done 落到另一只券。
            adjust = re.fullmatch(
                r'(?:这笔|这个|本笔|刚才那笔)?\s*(?:不要了|不收了|不出了|取消|撤单|撤掉|撤销|撤了|作废|算了'
                r'|(?:数量|量|金额)?(?:改到|改成|改为|改量)\s*(?:为|成)?\s*[\d.]+[万亿千kw]*)[吧了哦呀]*',
                reply, re.I)
            invalid_size = (is_sent and not take_action and re.match(
                r'^(?:那|我们?|可以|好的?[,， ]*){0,3}(?:点|给我|要|拿|收)(?:个)?\s*[-+\d]', reply)
                and not (QUESTION_MARKER_RE.search(reply) or CONDITIONAL_RE.search(reply)))
            if action in ('B1', 'B4', 'B5') or plain or take_action or invalid_size or adjust:
                proof = request or confirmation or {}
                constrained = _inquiry_by_id(state, proof.get('inquiry_id'))
                if plain and (confirmation or (request and not is_sent)):
                    state['sources'][mid]['priced_take_transparent'] = True
                    gate_reasons.append('ACK_NO_CONTEXT')
                    intents.append('ACK')
                    return True
                state['sources'][mid]['priced_take_blocked'] = True
                if (not constrained or constrained.get('version') != proof.get('version') or (request and not is_sent)
                        or not _same_recent_dialog(last, message)
                        or _is_focus_closed(state, constrained) or not _inquiry_on_message_day(state, constrained, message)):
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_INQUIRY_TARGET'})
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    attribution_records.append(('UNRESOLVED', '上一条点券价未唯一匹配有效对手报价，不能改用其他询价'))
                    return True
                reference = dict(reference or {}, confirmed_inquiry_id=constrained['inquiry_id'])
                refs = {constrained['inquiry_id']}
                accepted_limit = proof.get('accepted_volume_wan')
                if take_action and take_action['amount']:
                    take_size = parse_single_volume(take_action['amount'])
                    invalid_size = take_size is None or take_size <= 0 or take_size > constrained['fields']['counter_volume_wan']
                if invalid_size or (accepted_limit and (take_size or stated_size or 0) > accepted_limit):
                    issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    return True
            elif not (_is_consider_request(reply) or _is_decor_only(reply)):
                state['sources'][mid]['check_take_interruption'] = True
        elif _classify_speech_act(s_no_emoji, is_sent)[1] == 'B5':
            fresh = _immediate_offer(state, message)
            if fresh:
                reference = dict(reference or {}, confirmed_inquiry_id=fresh['inquiry_id'])
                refs = {fresh['inquiry_id']}

    # 账户分配入口早于逐句解析，否定、条件或询问必须在它写入前生效。
    if ((ACCOUNT_KEYWORDS_RE.search(s_no_emoji) or re.search(r'放(?:在)?\S+\d+号', s_no_emoji))
            and (_AMEND_REFUSAL.search(s_no_emoji) or CONDITIONAL_RE.search(s_no_emoji))):
        gate_reasons.append('NEGATION')
        if rep is not None:
            rep.open_line(s_no_emoji)
            rep.gate('NEGATION', speech_act='HOLD_CHAT')
            rep.close_line('IGNORED')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return True

    # 1. 处理全局多券指令：
    # 1a) "二永放西藏822，其他放耀世6" / "二永放在西藏822"
    if is_sent and re.search(r'二永\s*放(?:在)?', s_no_emoji) and not QUESTION_MARKER_RE.search(s_no_emoji):
        eryong_m = re.search(r'二永\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        other_m = re.search(r'(?:其他|其余|剩下(?:的)?(?:全部)?)\s*放(?:在)?\s*([^\s,，。；]+)', s_no_emoji)
        eryong_acc = eryong_m.group(1) if eryong_m else None
        other_acc = other_m.group(1) if other_m else None
        applied = False
        eligible = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
        if not eligible and eryong_acc:
            # 历史询价的末几张并不代表同一成交批次。品种只能限定范围，不能替多笔成交分配户名。
            deals = _live_deals(state)
            recent = state.get('turn_seq', 0) - (state.get('last_closed_turn_seq') or -99) <= 4
            batch = [d for d in deals if recent and d.get('source_message_id') == deals[-1].get('source_message_id')]
            by_category = [d for d in batch if classify_bond_category(
                d['fields'].get('bond_name'), d['fields'].get('bond_code')) == '二永']
            selected = _inquiry_by_id(state, by_category[0].get('inquiry_id')) if len(by_category) == 1 else None
            if not selected or _deal_for_inquiry(state, selected) is None or other_acc:
                _utterance_hold_account(uctx, ' / '.join(v for v in (eryong_acc, other_acc) if v), 'category')
                return True
            eligible = [selected]
        for inq in eligible:
            cat = classify_bond_category(inq['fields'].get('bond_name'), inq['fields'].get('bond_code'))
            acc = eryong_acc if cat == '二永' else other_acc
            if acc:
                before_f = copy.deepcopy(inq['fields'])
                inq['fields']['our_account_raw'] = acc
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_f,
                    after_fields=inq['fields'],
                    attribution_level='L1_EXPLICIT_BOND',
                    raw_tokens={'our_account_raw': (acc, None)},
                    message_id=mid,
                )
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                applied = True
        if applied:
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                seg_rec.written_fields.append('our_account_raw')
                seg_rec.target_refs.extend(target_inquiry_ids)
                if eryong_m:
                    seg_rec.add_consumed(*eryong_m.span(1), 'account', eryong_acc, field='our_account_raw', side='our')
                if other_m:
                    seg_rec.add_consumed(*other_m.span(1), 'account', other_acc, field='our_account_raw', side='our')
                rep.close_line('RESOLVED')
            intents.append('SUPPLEMENT')
            attribution_records.append(('L1_EXPLICIT_BOND', '按二永/其他品种批量分配本方产品户'))
            return True

    # 1a2) S7：成交后的账户分配句（如「辽能中诚配置3号、华能瑞诚18各放5k，剩下的全部放汇鑫29」、「汇通 中信信托班公4 1KW 中诚汇鑫15 1KW」）：
    #      只补写对应成交及其询价的本方户名/分配明细，不改成交价、量、方向，不新建询价，不报 DEAL_LOCKED。
    product_change = _PRODUCT_LABEL_RE.search(s_no_emoji) and _PRODUCT_CHANGE_RE.search(s_no_emoji)
    if is_sent and not product_change and _consume_post_deal_allocation(
        state,
        message,
        s_no_emoji,
        amendment_results=amendment_results,
        current_items=current_items,
        intents=intents,
        attribution_records=attribution_records,
        target_inquiry_ids=target_inquiry_ids,
        rep=rep,
        issues=issues,
    ):
        return True

    # 1b) "这几只都收了" / "这三个都点一下" / "都可以点" / "收 都给我把" / "这两个 给我吧" / "这几个也给我吧"
    sent_reference = (state.get('focus_bond_info') or {}).get('message_id') == mid
    has_formatted_quote = bool(quote_results) or same_message_quote is not None or sent_reference
    if _COLLECTIVE_PARTIAL_RE.search(re.sub(r'\s+', '', s_no_emoji)) and _COLLECTIVE_ACTION_RE.search(s_no_emoji):
        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
        gate_reasons.append('NO_TARGET')
        intents.append('CHAT')
        attribution_records.append(('UNRESOLVED', '局部例外范围不明，未修改或拍板任何标的'))
        return True
    batch_take = BATCH_TAKE_RE.search(s_no_emoji) if (is_sent and message.get('conversation_type') != 'group') else None
    if batch_take and (
        QUESTION_MARKER_RE.search(s_no_emoji) or CONFIRM_NEGATION_GUARD_RE.search(s_no_emoji)
        or CONDITIONAL_RE.search(s_no_emoji)
    ):
        batch_take = None
    if batch_take:
        batch = _batch_take_targets(state, message, s_no_emoji, refs, referenced)
        # “都要”也可接受刚刚给出的单券全部数量。没有可承接批次时交给原 B1 路径。
        if not batch and _classify_speech_act(s_no_emoji, True)[1] == 'B1':
            focus = _inquiry_by_id(state, state.get('focus_inquiry_id'))
            if (focus and not _is_focus_closed(state, focus) and focus.get('last_proposer') == 'counter'
                    and focus.get('updated_turn_seq') == state['turn_seq'] - 1):
                batch_take = None
    if batch_take:
        if not _take_quote_group(state, batch, message, 'bid', current_items, target_inquiry_ids, target_quote_ids, issues):
            gate_reasons.append('NO_TARGET')
            if not issues:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
            intents.append('ACK')
            return True
        if rep is not None:
            seg_rec = rep.open_line(s_no_emoji)
            seg_rec.speech_act = 'PURE_CONFIRM'
            seg_rec.target_refs.extend(state['recent_batch_inquiry_ids'])
            seg_rec.add_consumed(*batch_take.span(), 'confirm', batch_take.group(0))
            rep.close_line('RESOLVED')
        intents.append('MATCH_CONFIRM' if ('要了' in s_no_emoji or '收了' in s_no_emoji) else 'NEW_INQUIRY')
        attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量承接上一组行情 ({len(state['recent_batch_inquiry_ids'])}笔)"))
        return True

    # 1b2) 对手方发送 "all" / "全部" / "全要" / "都要" 批量拍板当前会话内我方多笔活跃询价（如 case15 Turn 4 "all"）
    m_1b2 = (
        re.fullmatch(r'(?:all|全部|全|全要|都要)\s*(?:tkn|taken|要了|收了)?\s*[!！。.~～]*', s_no_emoji, re.I)
        if (not is_sent and message.get('conversation_type') != 'group')
        else None
    )
    if m_1b2:
        counter_buy_1b2 = bool(re.search(r'全要|都要|tkn|taken|要了|收了', s_no_emoji, re.I))
        domain, group = _collective_targets(state, message, reference or {})
        cand_inqs = [
            i for i in group
            if domain == 'order' and not _is_focus_closed(state, i)
            and (not referenced or _lot_is_referenced(i, refs))
            and _inquiry_on_message_day(state, i, message)
            and (not i.get('counterparty_sender_id') or i['counterparty_sender_id'] == message.get('sender_id'))
            and i.get('last_proposer') == 'our'
            and i['fields'].get('our_direction') in ('bid', 'ofr')
            and i['fields'].get('our_direction_source') != 'default_bid'
            and (not counter_buy_1b2 or i['fields'].get('our_direction') == 'ofr')
            and (i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None)
        ]
        if cand_inqs:
            for inq in cand_inqs:
                before_all = copy.deepcopy(inq['fields'])
                inf = inq['fields']
                if inf.get('yield_pct') is not None:
                    inf['counter_yield_pct'] = inf['yield_pct']
                    inf['counter_price_form'] = inf.get('our_price_form') or '收益率'
                if inf.get('volume_wan') is not None:
                    inf['counter_volume_wan'] = inf['volume_wan']
                inq['status'] = 'matched'
                inq['last_proposer'] = 'counter'
                inq['version'] += 1
                inq['updated_message_id'] = mid
                inq['updated_turn_seq'] = state.get('turn_seq', 0)
                if mid not in inq['source_message_ids']:
                    inq['source_message_ids'].append(mid)
                _enrich_inquiry_bid_ofr_highlight(inq)
                _record_amendment(
                    state,
                    amendment_results,
                    target_type='inquiry',
                    entity=inq,
                    before_fields=before_all,
                    after_fields=inf,
                    attribution_level='L5_TEMPORAL_FOCUS',
                    raw_tokens={},
                    message_id=mid,
                )
                current_items.append(copy.deepcopy(inq))
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
            state['recent_batch_inquiry_ids'] = list(dict.fromkeys(target_inquiry_ids))
            if rep is not None:
                seg_rec = rep.open_line(s_no_emoji)
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.extend(target_inquiry_ids)
                seg_rec.add_consumed(0, len(s_no_emoji), 'confirm', s_no_emoji)
                rep.close_line('RESOLVED')
            intents.append('MATCH_CONFIRM')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"对手批量拍板确认全部活跃询价 ({len(cand_inqs)}笔)"))
            return True

    # 1c) 多行共享方向头：如 "ofr \n25富春湾PPN001\n25民生银行二级资本债01" 或 "25南控02 (259253.SH) 32\nbid" / "23阳光人寿资本补充债01 (272380017.IB)\n41bid"
    raw_lines = [ln.strip() for ln in s_no_emoji.splitlines() if ln.strip() and not re.fullmatch(r'[~～!！。.,，]+', ln.strip())]
    joined_two_lines = False
    if len(raw_lines) == 2:
        if re.fullmatch(r'(?:bid|ofr|offer)', raw_lines[1], re.I):
            raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
            joined_two_lines = True
        elif (
            re.fullmatch(r'\d{1,4}(?:\.\d+)?%?\s*(?:bid|ofr|offer)', raw_lines[1], re.I)
            and not _bond_mention_starts(raw_lines[1], state)
        ):
            m0_spans = _bond_mention_starts(raw_lines[0], state)
            if len(m0_spans) == 1:
                rem0 = (raw_lines[0][:m0_spans[0][0]] + ' ' + raw_lines[0][m0_spans[0][1]:]).strip()
                if not re.search(r'\d|bid|ofr|offer|出|收', rem0, re.I):
                    raw_lines = [raw_lines[0] + ' ' + raw_lines[1]]
                    joined_two_lines = True
    shared_dir_header = None
    if len(raw_lines) >= 2 and re.fullmatch(r'(?:ofr|offer|bid)[:：]?', raw_lines[0], re.I):
        tok = raw_lines.pop(0).rstrip(':：').lower()
        shared_dir_header = 'ofr' if tok in ('ofr', 'offer') else 'bid'

    ack_ruling_full = _resolve_pure_ack_with_source(state, message)
    retreat = state.pop('_retreat_offer', None)
    if retreat and (retreat[0] != mid or not is_sent):
        retreat = None
    if retreat and not (retreat[1] and retreat[2]):
        gate_reasons.append('NO_TARGET')
        issues.append({'message_id': mid, 'code': 'UNRESOLVED_DEAL_REFERENCE'})
        intents.append('CHAT')
        return True
    ack_ruling = ack_ruling_full[:3] if ack_ruling_full is not None else None
    ack_src = ack_ruling_full[3] if ack_ruling_full is not None else None
    uctx.update(
        reference=reference,
        refs=refs,
        s_no_emoji=s_no_emoji,
        constrained=constrained,
        take_action=take_action,
        take_size=take_size,
        accepted_limit=accepted_limit,
        sent_reference=sent_reference,
        has_formatted_quote=has_formatted_quote,
        raw_lines=raw_lines,
        joined_two_lines=joined_two_lines,
        shared_dir_header=shared_dir_header,
        retreat=retreat,
        ack_ruling=ack_ruling,
        ack_src=ack_src,
    )
    return False


def _utterance_line_prelude(uctx: dict, raw_ln: str) -> dict | None:
    """口语解析逐行阶段 A：说话人极性、疑问/条件/拒绝/参考价门闩、严格改成交、应答拦截、撤单与纯方向补充。"""
    state = uctx['state']
    message = uctx['message']
    mid = uctx['mid']
    base_direction = uctx['base_direction']
    identity_profile = uctx['identity_profile']
    same_message_quote = uctx['same_message_quote']
    same_message_anchor = uctx['same_message_anchor']
    joined_two_lines = uctx['joined_two_lines']
    shared_dir_header = uctx['shared_dir_header']
    rep = uctx['rep']
    speech_act_hints = uctx['speech_act_hints']
    ack_ruling = uctx['ack_ruling']
    s_no_emoji = uctx['s_no_emoji']
    reference = uctx['reference']
    refs = uctx['refs']
    referenced = uctx['referenced']
    quote_results = uctx['quote_results']
    amendment_results = uctx['amendment_results']
    deal_results = uctx['deal_results']
    current_items = uctx['current_items']
    intents = uctx['intents']
    issues = uctx['issues']
    attribution_records = uctx['attribution_records']
    target_inquiry_ids = uctx['target_inquiry_ids']
    target_quote_ids = uctx['target_quote_ids']
    gate_reasons = uctx['gate_reasons']
    if rep is not None and rep.cur is not None:
        rep.close_line()
    # DIR-P0-3：逐行识别引用对话中的说话人前缀（如 `(1)本方:` / `我方:` / `(2)对方:` / `经纪商:`）及本方机器人标，
    # 保留单行极性而不把多说话人对话全部压平为外层 is_sent。
    if (
        re.match(r'^(?:(?:[（(]\d+\s*(?:本方|我方)?[)）]|[1-9]\.)\s*)?(?:本方|我方)\s*[:：]|^[（(]\d+\s*(?:本方|我方)[)）]', raw_ln)
        or _ends_with_own_bot_marker(raw_ln, identity_profile)
        or _starts_with_own_bot_marker(raw_ln, identity_profile)
    ):
        line_dir = 'sent'
    elif re.match(r'^(?:(?:[（(]\d+\s*(?:对方|经纪商)?[)）]|[1-9]\.)\s*)?(?:对方|经纪商)\s*[:：]|^[（(]\d+\s*(?:对方|经纪商)[)）]', raw_ln):
        line_dir = 'received'
    else:
        line_dir = base_direction
    # 本方转发单券盘口再说“你 bid 2.28”时，主语是对手。只调整该段的报价角色，
    # 不能改消息发送者，更不能将对手价格变成本方实盘。
    attributed = (same_message_anchor and base_direction=='sent' and line_dir=='sent' and
                  re.fullmatch(r'\s*(你们?|您|贵方|贵司)\s*(?:的\s*)?(bid|ofr|offer)\s*[:：]?\s*\d+\.\d+\s*%?\s*[!！。.~]*', raw_ln, re.I))
    if attributed:
        line_dir = 'received'
        raw_ln = raw_ln[attributed.end(1):].lstrip()
        state['sources'][mid]['reported_counter_quote'] = True
    direction = line_dir
    is_sent = (direction == 'sent')
    line_message = message if line_dir == base_direction else {**message, 'message_direction': line_dir}
    if attributed:
        line_message['sender_id'] = message.get('counterparty_sender_id')
    ln = _strip_own_bot_marker(raw_ln, identity_profile)
    # 仅剥离列表序号如 "(1)本方:" / "1. 112603030.IB" / "1.我方..."，绝不能误剥离小数收益率如 "2.02继续bid"、"2.23"
    ln = re.sub(
        r'^(?:[（(]\d+\s*(?:本方|我方|对方|经纪商)?[)）]\s*(?:(?:本方|我方|对方|经纪商)[:：])?|[1-9]\.\d+\s*[:：]\s*|[1-9]\.(?=\s*(?:本方|我方|对方|经纪商|\d{6,9}(?![0-9A-Za-z])))\s*(?:(?:本方|我方|对方|经纪商)[:：])?|(?:本方|我方|对方|经纪商)[:：])\s*',
        '',
        ln,
    ).strip()
    if not ln:
        return None
    synthetic_seg = joined_two_lines
    if shared_dir_header and not re.search(r'(?<![A-Za-z])(bid|ofr|offer)(?![A-Za-z])', ln, re.I):
        ln = f'{ln} {shared_dir_header}'
        synthetic_seg = True
    seg_rec = rep.open_line(ln, synthetic=synthetic_seg) if rep is not None else None
    seg_text_base = ln
    # === 填槽前门闩（在撤单、方向、价量提取之前执行）===
    # (a) 疑问/试探子句不改价、不改量、不改方向：先剔除疑问子句，只用剩余肯定句继续
    availability = _PRICED_AVAILABILITY.fullmatch(seg_text_base) if seg_text_base == s_no_emoji else None
    if availability:
        ln_kept, dropped_questions, q_spans, ln_blanked_q = seg_text_base, [], [], seg_text_base
    else:
        ln_kept, dropped_questions, q_spans, ln_blanked_q = _strip_question_clauses_with_spans(seg_text_base, is_sent)
    line_has_pending_ask = bool(
        is_sent and dropped_questions and any(re.search(r'问问|能不能|好点|谈谈|再看看', dq) for dq in dropped_questions)
    )
    if seg_rec is not None:
        for qa, qb in q_spans:
            seg_rec.add_consumed(qa, qb, 'question', seg_text_base[qa:qb])
    if dropped_questions:
        if not ln_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_kept):
            gate_reasons.append('QUESTION')
            if rep is not None:
                rep.gate('QUESTION', speech_act='QUESTION')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            # 疑问句不改价/量/方向，但句中点名的唯一债券要成为后续短句的焦点（如对方问「光大还能要吗」，我方再说「也给我吧」；
            # 若本方首次点名新券询问「281256.SH 26远沐02 有吗」，仅登记无价量券身份锚点供下轮「能出 3k」归属）
            q_joined = '；'.join(dropped_questions)
            q_ancs, _ = _match_explicit_bonds_in_text(state, q_joined)
            if not q_ancs:
                qb_code, qb_mkt, qb_name, _ = _extract_new_bond_from_line(q_joined)
                if qb_code or qb_name:
                    _upsert_bond_anchor(
                        state,
                        bond_code=qb_code,
                        bond_name=qb_name,
                        market=qb_mkt,
                        message_id=mid,
                    )
                    q_ancs, _ = _match_explicit_bonds_in_text(state, q_joined)
            if len(q_ancs) == 1:
                q_anc = q_ancs[0]
                q_inq = next(
                    (
                        i for i in reversed(_active_inquiries(state))
                        if _matches_anchor(i, q_anc)
                    ),
                    None,
                )
                if q_inq:
                    _set_focus(state, q_inq['inquiry_id'])
                else:
                    state['focus_inquiry_id'] = None
                if q_anc.get('last_quote_id'):
                    state['focus_quote_id'] = q_anc['last_quote_id']
                attribution_records.append((
                    'NONE',
                    f"疑问/试探句不改价、不改量、不改方向，仅把焦点切到 {q_anc.get('bond_name') or q_anc.get('bond_code')}",
                ))
                return None
            attribution_records.append(('NONE', f"疑问/试探句不改价、不改量、不改方向：{'；'.join(dropped_questions)[:60]}"))
            return None
        ln_work = ln_blanked_q
        ln = ln_kept
    else:
        ln_work = seg_text_base

    if _DOCUMENT_OBJECT_RE.search(ln_work):
        for piece in re.finditer(r'[^，,。；;！!]+', ln_work):
            if _document_request(piece[0]):
                start, end = piece.span()
                if seg_rec is not None:
                    seg_rec.add_consumed(start, end, 'hold', seg_text_base[start:end])
                ln_work = ln_work[:start] + ' ' * (end - start) + ln_work[end:]
        ln = ln_work.strip(' \t，,。；;！!~～')
        if not ln:
            gate_reasons.append('HOLD_CHAT')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            return None

    # (a2) R7: 条件预授权门闩（如 "不行就点哈"、"79也行 你看着不对就拿了吧"）
    ln_cond_kept, dropped_conds, cond_spans, ln_blanked_qc = _strip_conditional_clauses_with_spans(ln_work)
    line_had_conditional_stripped = bool(dropped_conds)
    if seg_rec is not None:
        for ca, cb in cond_spans:
            seg_rec.add_consumed(ca, cb, 'hold', seg_text_base[ca:cb])
    if dropped_conds:
        _kept_core = _strip_confirm_decor(ln_cond_kept).rstrip('呀啊哈哦喔嘛呢啦吧')
        _kept_is_hold_only = bool(_kept_core and not re.search(r'\d', _kept_core) and ACK_ONLY_RE.match(_kept_core))
        if not ln_cond_kept or not re.search(r'[0-9A-Za-z\u4e00-\u9fff]', ln_cond_kept) or _kept_is_hold_only:
            gate_reasons.append('CONDITIONAL')
            if rep is not None:
                rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            # R8: 无券无价条件句（如 R9 "不行就点哈"）回切到存在 has_pending_ask 的未结案询价，不改任何槽位
            if not re.search(r'\d', ln_work):
                pending_ask_inqs = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i) and i.get('has_pending_ask')]
                if len(pending_ask_inqs) == 1:
                    _set_focus(state, pending_ask_inqs[0]['inquiry_id'])
            attribution_records.append(('NONE', f"条件预授权句不触发拍板承接：{'；'.join(dropped_conds)[:60]}"))
            return None
        ln_work = ln_blanked_qc
        ln = ln_cond_kept

    ln_work, refused_spans = _mask_refused_terms(ln_work)
    if refused_spans:
        if seg_rec is not None:
            for ra, rb in refused_spans:
                seg_rec.add_consumed(ra, rb, 'hold', seg_text_base[ra:rb])
        ln = ln_work.strip(' \t，,。；;！!~～')
        if not ln:
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', '拒绝的价量不更新报价或询价'))
            return None

    # 参考价只保留在原消息及本轮核查记录中，不能改盘口，也不能让模型再补回这一价格。
    reference_prices = []
    without_reference = _mask_market_trades(ln_work, reference_prices)
    if without_reference != ln_work:
        gate_reasons.append('MARKET_TRADE_REFERENCE')
        if same_message_quote and len(reference_prices) == 1:
            for quote in quote_results:
                if quote['quote_id'] == same_message_quote['quote_id']:
                    quote['market_trade_reference'] = {'yield_pct': reference_prices[0], 'message_id': mid}
        ln_work = without_reference
        ln = ln_work.strip(' \t，,。；;！!~～')
        if not re.search(r'\d|点|拿|要|给我|给你|撤|改|取消|tkn|gvn|done', ln, re.I):
            if not intents:
                intents.append('CHAT')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            return None

    # 时长不参与报价、改量和纯应答的上文判定，保留原始证据的位置。
    if _DURATION_RE.search(ln):
        ln_work = _DURATION_RE.sub(lambda m: ' ' * len(m[0]), ln_work)
        ln = _DURATION_RE.sub(' ', ln).strip()
        if not ln or (not re.search(r'\d', ln) and re.search(r'等|稍后|一会|问问|看看', ln)):
            gate_reasons.append('HOLD_CHAT')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            return None
    if _KEEP_TERM.search(ln_work):
        keep = {bool(re.fullmatch(_SIZE_FIELD, m['field'])) for m in _KEEP_TERM.finditer(ln_work)}
        remainder = _KEEP_TERM.sub(lambda m: ' ' * len(m[0]), ln_work)
        if ((True in keep and (re.search(_SIZE_FIELD, remainder)
                               or amount_expression_spans(remainder, domain='spot') != ([], [])))
                or (False in keep and re.search(r'价|收益率', remainder))):
            gate_reasons.append('DEAL_VOLUME_CONFLICT')
            issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
            state['sources'][mid]['invalid_terms'] = True
            intents.append('CHAT')
            return None
        ln_work = remainder
        ln = remainder.strip(' ,，;；。')
        if not ln:
            gate_reasons.append('HOLD_CHAT')
            return None
    if re.search('改|更正|换', ln) and _AMEND_REFUSAL.search(ln):
        gate_reasons.append('NEGATION')
        if rep is not None:
            rep.gate('NEGATION', speech_act='HOLD_CHAT')
        return None
    if _consume_strict_deal_amend_utterance(
        state, line_message, ln, amendment_results=amendment_results, deal_results=deal_results,
        current_items=current_items, intents=intents, attribution_records=attribution_records, seg_rec=seg_rec,
        issues=issues, gate_reasons=gate_reasons, original_line=seg_text_base,
    ):
        return None

    # (a3) 应答语语义（统一口径）：整条消息是纯应答语时，含义只由最近上文决定。
    #      成交意向 → 按「好」走既有拍板路径（发言方轮次等既有门闩不变）；确定性修改 → 确认该修改（修改本身已在上文生效）；
    #      其他 → 无业务含义：不改状态价量、不挂询价。K9（在位数字 1/11/111）由此收窄。
    forced_ack_confirm = False
    if ack_ruling is None and _is_partial_element_ack(ln_work):
        # 单要素应答：不算确认成交、不拍板，不改状态价量；模型给的确认提示同样否决
        gate_reasons.append('PARTIAL_ELEMENT_ACK')
        if rep is not None:
            rep.gate('PARTIAL_ELEMENT_ACK', speech_act='HOLD_CHAT')
            p_hint = speech_act_hints.get(seg_rec.segment_id) if (seg_rec is not None and speech_act_hints) else None
            if p_hint is not None:
                rep.record_hint_result(str(p_hint.get('source_patch_id') or ''), False, 'ignored:PARTIAL_ELEMENT_ACK')
        if 'ACK' not in intents:
            intents.append('ACK')
        attribution_records.append(('NONE', f"单要素应答「{ln_work.strip()[:20]}」不算确认成交，不改状态与价量"))
        return None
    if ack_ruling is not None:
        ack_kind, ack_why, ack_target = ack_ruling
        if ack_kind == 'DEAL_INTENT':
            forced_ack_confirm = True
            ln = '好'
            ln_work = '好'
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"应答语确认：{ack_why}"))
        else:
            ack_gate = {'MODIFY': 'ACK_CONFIRM_MODIFY', 'DEAL_DONE': 'ACK_DEAL_DONE'}.get(ack_kind, 'ACK_NO_CONTEXT')
            gate_reasons.append(ack_gate)
            if rep is not None:
                rep.gate(ack_gate, speech_act='HOLD_CHAT')
            if 'ACK' not in intents:
                intents.append('ACK')
            if ack_kind == 'MODIFY' and ack_target and str(ack_target).startswith('si-'):
                target_inquiry_ids.append(ack_target)
            attribution_records.append(('NONE', f"应答语（{ack_kind}）：{ack_why}；不改状态与价量"))
            return None

    # (a3-1) 顶层意图拦截：纯在位/收到数字 1{1,6}（含问号/标点、与过程语或单券名同句）在进入撤单、方向、价量提取前即拦截
    if not forced_ack_confirm:
        _p1_base = _strip_emoji_tokens(ln_work).strip()
        if re.fullmatch(r'1{1,6}\s*[!！?？。.~～，,]*', _p1_base):
            gate_reasons.append('ACK_DIGITS')
            if rep is not None:
                rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
            if 'ACK' not in intents:
                intents.append('ACK')
            attribution_records.append(('NONE', f"整句 '{_p1_base}' 表示收到/在位，顶层意图拦截，不关联询价、不改价"))
            return None
        _p1_rem = _p1_base
        _p1_stripped = False
        _p1_lead = re.match(
            r'^(1{1,6})(?=(?:[,，](?!\d)|[、。！!？?~～]+|[\s]+(?!(?:[,+\-.)）:：]|bid|ofr|offer|点|要|拿|收|给|出|买|卖|行权|到期|万|亿|kw?|w|e|%|bp))))\s*(?:(?:[,，](?!\d)|[、。！!？?~～\s])+)',
            _p1_rem,
            re.I,
        )
        if _p1_lead:
            _p1_rem = _p1_rem[_p1_lead.end():].strip()
            _p1_stripped = True
        _p1_trail = re.search(
            r'(?<!bid)(?<!ofr)(?<!offer)(?<![价格收益率净全估值改到为成至给收买卖点拿要+\-])(?:(?<!\d)[，,]+|[、。！!？?~～]+|\s+)(1{1,6})\s*[!！?？。.~～]*$',
            _p1_rem,
            re.I,
        )
        if _p1_trail and not re.search(r'(?:bid|ofr|offer|价格?|收益率|净价|全价|估值|改|到|为|成|至|给|出|收|买|卖|点|拿|要|[+\-])\s*$', _p1_rem[:_p1_trail.start()], re.I):
            _p1_rem = _p1_rem[:_p1_trail.start()].strip(' \t，,、。！!？?~～')
            _p1_stripped = True
        if _p1_stripped:
            if (
                not _p1_rem
                or ACK_ONLY_RE.match(_p1_rem)
                or _is_pure_ack(_p1_rem)
                or _is_decor_only(_p1_rem)
                or re.fullmatch(
                    r'(?:(?:我|我们)?(?:去|先|再)?(?:问问?|看看|看下|看一下|查下|核实下|确认下|聊下)|'
                    r'稍等(?:一下|下)?|等(?:一下|下|我(?:问问?|看看|确认下))|马上(?:好|来)?|在的?|来了)'
                    r'[哈啊呀吧哦喔嘛呢啦!！?？。.~～，,\s]*',
                    _p1_rem,
                )
            ):
                gate_reasons.append('ACK_DIGITS')
                if rep is not None:
                    rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                attribution_records.append(('NONE', f"顶层意图拦截在位数字与过程语「{ln_work.strip()[:24]}」，不进入方向与价量解析"))
                return None
            _p1_bo_keys = _bond_only_keys(state, _p1_rem)
            if _p1_bo_keys:
                _p1_bo_deal = any(
                    _bond_identity_keys((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name')) & _p1_bo_keys
                    for d in _live_deals(state)
                )
                _p1_bo_open = next(
                    (
                        i for i in reversed(_active_inquiries(state))
                        if not i.get('deal_locked')
                        and _bond_identity_keys(i['fields'].get('bond_code'), i['fields'].get('bond_name')) & _p1_bo_keys
                    ),
                    None,
                )
                if _p1_bo_deal and _p1_bo_open is None:
                    gate_reasons.append('DEAL_LOCKED')
                    if rep is not None:
                        rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
                    if 'CHAT' not in intents:
                        intents.append('CHAT')
                else:
                    if _p1_bo_open is not None:
                        _set_focus(state, _p1_bo_open['inquiry_id'])
                    gate_reasons.append('ACK_DIGITS')
                    if rep is not None:
                        rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
                    if 'ACK' not in intents:
                        intents.append('ACK')
                attribution_records.append(('NONE', f"顶层意图拦截在位数字+券名「{ln_work.strip()[:24]}」，不作收益率或数量"))
                return None
            # 若剩余部分含真实业务内容（如 '11 250205.IB 2.25 bid 5000'），在顶层先剥离在位 1{1,6} 再进入方向/价量
            ln_work = _p1_rem
            ln = _p1_rem

    bare_core = None if forced_ack_confirm else _bare_numeric_core(ln)
    # 成交后整句只有券名/券码（指定标的）：该券已有有效成交、又没有在谈的未锁定询价时，按成交锁定处理，
    # 我方、对手发都一样（DEAL_LOCKED，不改状态、不另开询价）
    if not forced_ack_confirm:
        bo_keys = _bond_only_keys(state, ln_work)
        if bo_keys:
            bo_deal = any(
                _bond_identity_keys((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name')) & bo_keys
                for d in _live_deals(state)
            )
            bo_open = any(
                not i.get('deal_locked')
                and _bond_identity_keys(i['fields'].get('bond_code'), i['fields'].get('bond_name')) & bo_keys
                for i in _active_inquiries(state)
            )
            if bo_deal and not bo_open:
                gate_reasons.append('DEAL_LOCKED')
                if rep is not None:
                    rep.gate('DEAL_LOCKED', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', f"成交后只点名券「{ln_work.strip()[:20]}」：成交锁定，不改原成交，也不另开询价"))
                return None
    if bare_core is not None:
        # (b) K9: 整句全为 1（1/11/111/1111/11111…）表示收到/在位，不改价、不换券、不挂载任何询价单
        if re.fullmatch(r'1{1,6}', bare_core):
            gate_reasons.append('ACK_DIGITS')
            if rep is not None:
                rep.gate('ACK_DIGITS', speech_act='HOLD_CHAT')
            if 'ACK' not in intents:
                intents.append('ACK')
            attribution_records.append(('NONE', f"整句 '{bare_core}' 表示收到/在位，不关联询价，不改价"))
            return None
        # (c) 整句两位且以 0 开头（如 02）是无法对应价格缩写规则的未知数字碎片
        if re.fullmatch(r'0\d', bare_core):
            gate_reasons.append('UNKNOWN_SHORT_CODE')
            if rep is not None:
                rep.gate('UNKNOWN_SHORT_CODE')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', f"整句 '{bare_core}' 为未知数字碎片，不作收益率"))
            return None
        # (d) 多券并存且无引用时，孤立尾数不猜落在哪一只
        if re.fullmatch(r'\d{2,4}', bare_core) and not (reference and reference.get('has_reference')) and same_message_anchor is None:
            act_now = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
            cand_keys = (
                {_norm_bond_name_key(i['fields'].get('bond_name')) or str(i['fields'].get('bond_code') or '') for i in act_now}
                if act_now
                else set((state.get('bond_anchors') or {}).keys())
            )
            if len(cand_keys) > 1:
                gate_reasons.append('AMBIGUOUS_ORPHAN_SHORTHAND')
                if rep is not None:
                    rep.gate('AMBIGUOUS_ORPHAN_SHORTHAND')
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_SHORTHAND_TARGET'})
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append((
                    'UNRESOLVED',
                    f"多只债券并存且无引用，孤立尾数 '{bare_core}' 不猜测归属（AMBIGUOUS_SHORTHAND_TARGET）",
                ))
                return None

    # 撤单检测（R8 第4条 + R9）：小写 ref/REF!、显式 "bid 2.33% 0"（数量为 0）或显式中文撤单/撤掉/撤销/作废指令
    has_ref_cancel = bool(re.search(r'(?<![A-Za-z])ref(?![A-Za-z])|REF!', ln, re.I))
    zero_vol_cancel = bool(re.search(
        r'(?<![A-Za-z])(?:(?:bid|ofr)\s+\d+(?:\.\d+)?%?|\d+(?:\.\d+)?%?\s+(?:bid|ofr))\s+0\s*$', ln, re.I,
    ))
    # 明确要求撤销报价时只处理报价本身。引用不唯一、已结案或引用失效时不得改动旁边的询价或成交。
    quote_only_cancel = re.fullmatch(
        r'(?:(?:撤销|撤掉|取消|作废)\s*(?:这笔|该笔|本笔)?报价|(?:这笔|该笔|本笔)?报价\s*(?:撤销|撤掉|取消|作废))'
        r'(?:吧|了|哦|呀)?\s*[!！。.~～]*', ln,
    )
    has_cn_cancel = bool(
        quote_only_cancel or
        re.search(
            r'(?<!不)(?<!别)(?<!未)(?<!没)(?:撤单|撤掉|撤销|撤了|报价作废|询价作废|(?:这笔|这个|本笔|刚才那笔)?(?:取消|作废|不出了|不收了|不要了))(?:吧|了|哦|呀)?\s*[!！。.~～]*$',
            ln,
        )
        or re.fullmatch(
            r'(?:这笔|这个|本笔|报价|询价)?\s*(?:撤单|撤掉|撤销|撤了|作废|取消|算了)(?:吧|了|哦|呀)?\s*[!！。.~～]*',
            ln,
        )
    )
    if has_ref_cancel or zero_vol_cancel or has_cn_cancel:
        if re.search(r'(?:不要|无需|不必|不用|别|不|未|没)\s*(?:撤|取消|作废|ref)', ln, re.I):
            gate_reasons.append('NEGATION')
            if rep is not None:
                rep.gate('NEGATION', speech_act='HOLD_CHAT')
            return None
        explicit_ancs_pre, c_anc_spans_pre = _match_explicit_bonds_in_text(state, ln)
        bcode_pre, bmkt_pre, bname_pre, c_new_spans_pre = _extract_new_bond_from_line(ln)
        if (bcode_pre or bname_pre) and explicit_ancs_pre:
            if not any(
                (bcode_pre and a.get('bond_code') == bcode_pre) or (bname_pre and a.get('bond_name') == bname_pre)
                for a in explicit_ancs_pre
            ):
                explicit_ancs_pre = []
        c_masked_pre = list(ln)
        for a_i, b_i in [*c_anc_spans_pre, *c_new_spans_pre]:
            for k_i in range(max(0, a_i), min(len(c_masked_pre), b_i)):
                c_masked_pre[k_i] = ' '
        c_work_pre = re.sub(r'(?<![0-9])0\s*$', ' ', ''.join(c_masked_pre)) if zero_vol_cancel else ''.join(c_masked_pre)
        c_dec_yields_pre = [
            float(m_y.group(1))
            for m_y in re.finditer(r'(?<![0-9.])(\d+\.\d+)%?', c_work_pre)
            if 0.3 <= float(m_y.group(1)) <= 15.0
        ]
        c_digit_toks_pre = (
            [m_d.group(1) for m_d in re.finditer(r'(?<![0-9.])(\d{2,4})(?![0-9.%号])', c_work_pre)]
            if not c_dec_yields_pre
            else []
        )
        # 业务口径：裸撤单（无显式券/价/指示词、非 ref、非 0 量、非撤销报价/不出了/不要了/取消）必须要么有消息引用、要么处于成交阶段；
        # 询报价阶段无引用说撤单，不处理（不撤任何询价或报价）。
        is_bare_cancel = bool(
            re.fullmatch(r'撤单(?:吧|了|哦|呀)?\s*[!！。.~～]*', ln)
            and not has_ref_cancel
            and not zero_vol_cancel
            and not quote_only_cancel
            and not explicit_ancs_pre
            and not bcode_pre
            and not bname_pre
            and not c_dec_yields_pre
            and not c_digit_toks_pre
        )
        if is_bare_cancel and not referenced and not message.get('target_quote_id'):
            focus_stage_c = (state.get('conversation_focus') or {}).get('stage')
            act_inqs_c = _active_inquiries(state)
            act_quotes_c = [q for q in state.get('quotes', []) if q.get('status') == 'active']
            live_deals_c = [d for d in _live_deals(state) if _deal_on_message_day(state, d, message)]
            in_deal_stage_c = bool(focus_stage_c == 'deal' or (not act_inqs_c and not act_quotes_c and live_deals_c))
            if not in_deal_stage_c:
                gate_reasons.append('NO_TARGET')
                if rep is not None:
                    rep.gate('NO_TARGET', speech_act='HOLD_CHAT')
                if 'CHAT' not in intents:
                    intents.append('CHAT')
                attribution_records.append(('NONE', '询报价阶段无引用说撤单，不处理且不撤销任何询价或报价'))
                return None
            # 仅当无在途 matched 询价（独立成交单/已结案 formal 成交）时直接按成交撤回；
            # 存在口头 matched 询价时继续走下方统一撤单路径，确保同步撤销关联成交并将父询价置为 cancelled。
            if not act_inqs_c:
                fids_c = (
                    ((state.get('conversation_focus') or {}).get('group_ids')
                     or (state.get('conversation_focus') or {}).get('ids') or [])
                    if focus_stage_c == 'deal'
                    else []
                )
                deal_cands_c = [d for d in live_deals_c if d['deal_id'] in fids_c] if fids_c else live_deals_c
                gate_reasons.append('CANCEL')
                if rep is not None:
                    rep.gate('CANCEL', speech_act='CANCEL_INTENT')
                if len(deal_cands_c) == 1:
                    _withdraw_deal(state, deal_cands_c[0], mid, target_inquiry_ids)
                    if deal_results is not None:
                        deal_results.append(copy.deepcopy(deal_cands_c[0]))
                    attribution_records.append(('L5_TEMPORAL_FOCUS', f"成交阶段撤单，撤销当前成交 {deal_cands_c[0]['deal_id']}"))
                else:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                    attribution_records.append(('UNRESOLVED', '成交阶段存在多笔成交且无唯一撤单目标'))
                if 'CANCEL' not in intents:
                    intents.append('CANCEL')
                return None
        gate_reasons.append('CANCEL')
        if rep is not None:
            rep.gate('CANCEL', speech_act='CANCEL_INTENT')
            m_cref = re.search(r'(?<![A-Za-z])ref!?|撤单|撤掉|撤销|撤了|报价作废|询价作废|取消|作废|算了', seg_text_base, re.I)
            if m_cref:
                seg_rec.add_consumed(*m_cref.span(), 'confirm', m_cref.group(0))
        if quote_only_cancel:
            closed = _closed_quote_ids(state)
            candidates = [
                q for q in state['quotes']
                if q.get('status') == 'active' and q.get('quote_id') not in closed
                and (not referenced or _lot_is_referenced(q, refs))
            ]
            if len(candidates) == 1:
                _cancel_active_quote(state, candidates[0], mid, quote_results, target_quote_ids)
                attribution_records.append(('L2_REPLY_REFERENCE' if referenced else 'L3_UNIQUE_ACTIVE',
                                            '撤销已唯一定位的活跃报价'))
            else:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                attribution_records.append(('UNRESOLVED', '未能唯一定位可撤销的报价'))
            if 'CANCEL' not in intents:
                intents.append('CANCEL')
            return None
        if any(eid.startswith(('bd-', 'sd-')) for eid in refs):
            target = _reply_targets_deal(state, message)
            if target is None:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
            else:
                _withdraw_deal(state, target, mid, target_inquiry_ids)
                if deal_results is not None:
                    deal_results.append(copy.deepcopy(target))
            intents.append('CANCEL')
            return None
        explicit_ancs, c_anc_spans = explicit_ancs_pre, c_anc_spans_pre
        bcode, bmkt, bname, c_new_spans = bcode_pre, bmkt_pre, bname_pre, c_new_spans_pre
        c_dec_yields = c_dec_yields_pre
        c_digit_toks = c_digit_toks_pre
        target_inq, target_anc, lvl, rsn = _resolve_target_context(
            state, message, ln, explicit_ancs, c_dec_yields, c_digit_toks, reference=reference
        )
        act_inqs = _active_inquiries(state)
        act_quotes = [q for q in state.get('quotes', []) if q.get('status') == 'active']
        act_quote_bkeys = {
            _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
            for q in act_quotes
        }

        cancel_target_inq = None
        if target_anc and lvl == 'L1_EXPLICIT_BOND' and not (bcode and target_anc.get('bond_code') and bcode != target_anc.get('bond_code')):
            bkey = target_anc['bond_key']
        elif bcode or bname:
            bkey = _find_anchor_key(state, bcode, bname) or _bond_key(bcode, bname)
        elif target_anc and lvl in ('L2_REPLY_REFERENCE', 'L3_UNIQUE_ACTIVE', 'L4_PRICE_ANCHOR'):
            bkey = target_anc['bond_key']
        elif not act_inqs and len(act_quote_bkeys) == 1:
            bkey = next(iter(act_quote_bkeys))
            lvl = 'L3_UNIQUE_ACTIVE'
            rsn = f'会话唯一活跃报价债券 {bkey}'
        elif len(act_inqs) == 1:
            cancel_target_inq = act_inqs[0]
            bkey = _bond_key(act_inqs[0]['fields'].get('bond_code'), act_inqs[0]['fields'].get('bond_name'))
            lvl = 'L3_UNIQUE_ACTIVE'
            rsn = f"会话唯一活跃询价 {act_inqs[0]['inquiry_id']}"
        else:
            # 若存在已拍板待成交（matched）询价或本方已报出价量的活跃询价（如 R223 "满了 ref" 撤销刚拍板的 24徽商银行永续债01，而非本方尚未报价的寻券单），优先撤销最近一笔本方有价量的待成交/活跃询价
            matched_inqs = [i for i in act_inqs if i.get('status') == 'matched']
            our_priced_inqs = [
                i for i in act_inqs
                if i['fields'].get('yield_pct') is not None or i['fields'].get('volume_wan') is not None
            ]
            target_has_our_order = bool(
                target_inq is not None
                and (
                    not is_sent
                    or target_inq['fields'].get('yield_pct') is not None
                    or target_inq['fields'].get('volume_wan') is not None
                )
            )
            if len(matched_inqs) == 1:
                cancel_target_inq = matched_inqs[0]
                bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                lvl = 'L5_TEMPORAL_FOCUS'
                rsn = f"撤销当前待成交询价 {cancel_target_inq['inquiry_id']}"
            elif is_sent and not target_has_our_order and (matched_inqs or our_priced_inqs):
                cancel_target_inq = (matched_inqs or our_priced_inqs)[-1]
                bkey = _bond_key(cancel_target_inq['fields'].get('bond_code'), cancel_target_inq['fields'].get('bond_name'))
                lvl = 'L5_TEMPORAL_FOCUS'
                rsn = f"撤销本方最近有效报价/待成交询价 {cancel_target_inq['inquiry_id']}"
            elif target_inq is not None and act_inqs:
                cancel_target_inq = target_inq
                bkey = _bond_key(target_inq['fields'].get('bond_code'), target_inq['fields'].get('bond_name'))
            else:
                bkey = None

        if bkey is None and (len(act_inqs) > 1 or len(act_quotes) > 1):
            issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
            if 'CANCEL' not in intents:
                intents.append('CANCEL')
            attribution_records.append((
                'UNRESOLVED',
                '会话存在多条活跃报价或询价且无唯一撤单目标（AMBIGUOUS_CANCEL_TARGET）',
            ))
            return None

        c_code_ref = bcode or (cancel_target_inq['fields'].get('bond_code') if cancel_target_inq else None) or (target_anc.get('bond_code') if target_anc else None)
        c_name_ref = bname or (cancel_target_inq['fields'].get('bond_name') if cancel_target_inq else None) or (target_anc.get('bond_name') if target_anc else None)

        # 同券不同档不能共用撤单。只缩小作用范围，不改原有单券撤单与成交撤回逻辑。
        same_inqs = [i for i in state['inquiries'] if _inquiry_matches_bond(i, c_code_ref, c_name_ref)]
        same_qs = [q for q in act_quotes if _inquiry_matches_bond(q, c_code_ref, c_name_ref)]
        if len(same_inqs) > 1 or len(same_qs) > 1 or (refs and (same_inqs or same_qs)):
            open_inqs = [i for i in same_inqs if not _is_focus_closed(state, i)]
            side, quote_side = _detect_direction(ln, direction, identity_profile=identity_profile)
            price = c_dec_yields[0] if len(c_dec_yields) == 1 else None
            chosen = _inquiry_lot(open_inqs, refs, side, (price, None, None), None, counter=not is_sent)
            if chosen:
                act_inqs = [chosen]
                act_quotes = [q for q in same_qs if q['quote_id'] in (chosen.get('related_quote_ids') or [])]
            else:
                act_inqs = []
                act_quotes = [
                    q for q in same_qs if q['quote_id'] not in _closed_quote_ids(state)
                    and (_lot_is_referenced(q, refs) if refs else (
                        price is not None and _num_close(q['fields'].get('yield_pct'), price)
                        and (not quote_side or q['fields'].get('quote_side') == quote_side)
                    ))
                ]
            if not act_inqs and len(act_quotes) != 1:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                if 'CANCEL' not in intents:
                    intents.append('CANCEL')
                attribution_records.append(('UNRESOLVED', '同券多档撤单未唯一定位，保留全部原单'))
                return None
            if len(act_quotes) > 1:
                act_quotes = [q for q in act_quotes if _lot_is_referenced(q, refs)]

        cancelled_any = False
        if bkey is not None or len(act_inqs) == 1 or len(act_quotes) == 1:
            selected = [
                inq for inq in act_inqs
                if (cancel_target_inq is not None and inq['inquiry_id'] == cancel_target_inq['inquiry_id'])
                or bkey is None
                or _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name')) == bkey
                or _inquiry_matches_bond(inq, c_code_ref, c_name_ref)
            ]
            if not _withdraw_matched_before_cancel(state, selected, mid, deal_results):
                issues.append({'message_id': mid, 'code': 'DEAL_VOLUME_CONFLICT'})
                gate_reasons.append('DEAL_VOLUME_CONFLICT')
                intents.append('CHAT')
                return None
            for inq in selected:
                inq['status'] = 'cancelled'
                inq['version'] += 1
                inq['updated_message_id'] = mid
                if state.get('focus_inquiry_id') == inq['inquiry_id']:
                    _set_focus(state, None)
                target_inquiry_ids.append(inq['inquiry_id'])
                _link_message_entity(state, mid, inq['inquiry_id'])
                cancelled_any = True
            for q in act_quotes:
                if (
                    bkey is None
                    or _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name')) == bkey
                    or _inquiry_matches_bond(q, c_code_ref, c_name_ref)
                ):
                    _cancel_active_quote(state, q, mid, quote_results, target_quote_ids)
                    cancelled_any = True
        if not cancelled_any and (bcode or bname):
            # 独立撤单语料（如 A006 之前无前序状态）：生成一条完整标准字段的 status='cancelled' 报价记录体现撤单结果
            qid = _alloc_id(state, 'quote', 'sq')
            ym = re.search(r'(\d+\.\d+)%?', ln)
            y_val = float(ym.group(1)) if ym else None
            c_side = 'bid' if re.search(r'(?<![A-Za-z])bid(?![A-Za-z])', ln, re.I) else 'ofr'
            c_fields = _default_quote_fields(
                bond_code=bcode,
                market=bmkt or infer_market(bcode or ''),
                bond_name=bname,
                quote_side=c_side,
                bid_yield_pct=y_val if c_side == 'bid' else None,
                ofr_yield_pct=y_val if c_side != 'bid' else None,
                bid_volume_wan=0.0 if c_side == 'bid' else None,
                ofr_volume_wan=0.0 if c_side != 'bid' else None,
                yield_pct=y_val,
                volume_wan=0.0,
                price_notation='ABSOLUTE',
                raw_price_token=ym.group(1) if ym else None,
                anchor_yield_pct=y_val,
            )
            enrich_delivery_date_fields(c_fields, message.get('message_time'))
            q_cancel = {
                'quote_id': qid,
                'version': 1,
                'status': 'cancelled',
                'source_message_id': mid,
                'updated_message_id': mid,
                'source_message_ids': [mid],
                'sender_id': message.get('sender_id'),
                'message_direction': direction,
                'fields': c_fields,
                'evidence_text': str(raw_ln)[:200],
            }
            state['quotes'].append(q_cancel)
            quote_results.append(copy.deepcopy(q_cancel))
            target_quote_ids.append(qid)
            _link_message_entity(state, mid, qid)
        if 'CANCEL' not in intents:
            intents.append('CANCEL')
        attribution_records.append((lvl if (target_anc or bkey) else 'L1_EXPLICIT_BOND', rsn if (target_anc or bkey) else '显式撤单指令'))
        return None

    # 紧邻上一条（或上一批多笔/同券多档）无方向行情的纯方向补充行（如 H141 -> H142 "bid"，或 case38/case39 多笔行情后紧跟单独一行 "ofr"）
    pure_side_m = re.fullmatch(r'(bid|ofr|offer)\s*[*~～!！]*', ln, re.I)
    if pure_side_m and state.get('focus_quote_id'):
        side_norm = 'bid' if pure_side_m.group(1).lower() == 'bid' else 'ofr'
        prev_turn_quotes = [
            q for q in state['quotes']
            if _quote_turn(q) == state.get('turn_seq', 0) - 1
            and q.get('message_direction') == direction
            and q.get('status') == 'active'
            and (not referenced or _lot_is_referenced(q, refs))
        ]
        if prev_turn_quotes:
            sup_qids: list[str] = []
            for fq in prev_turn_quotes:
                qf = fq['fields']
                y_val = qf.get('yield_pct') or qf.get('ofr_yield_pct') or qf.get('bid_yield_pct')
                v_val = qf.get('volume_wan') or qf.get('ofr_volume_wan') or qf.get('bid_volume_wan')
                qf['quote_side'] = side_norm
                qf['supplemented_side_on_message_id'] = mid
                if side_norm == 'bid':
                    qf['bid_yield_pct'], qf['bid_volume_wan'] = y_val, v_val
                    qf['ofr_yield_pct'], qf['ofr_volume_wan'] = None, None
                else:
                    qf['ofr_yield_pct'], qf['ofr_volume_wan'] = y_val, v_val
                    qf['bid_yield_pct'], qf['bid_volume_wan'] = None, None
                fq['version'] += 1
                fq['updated_message_id'] = mid
                fq['updated_turn_seq'] = state['turn_seq']
                fq['updated_epoch_hours'] = _message_epoch_hours(message.get('message_time'))
                anc_k = _field_anchor_key(state, qf)
                if anc_k and anc_k in state['bond_anchors']:
                    anc_obj = state['bond_anchors'][anc_k]
                    anc_obj['quote_side'] = side_norm
                    anc_obj['bid_yield_pct'] = qf['bid_yield_pct']
                    anc_obj['bid_volume_wan'] = qf['bid_volume_wan']
                    anc_obj['ofr_yield_pct'] = qf['ofr_yield_pct']
                    anc_obj['ofr_volume_wan'] = qf['ofr_volume_wan']
                quote_results.append(copy.deepcopy(fq))
                target_quote_ids.append(fq['quote_id'])
                sup_qids.append(fq['quote_id'])
                _link_message_entity(state, mid, fq['quote_id'])
            if len(sup_qids) >= 2:
                state['recent_batch_quote_ids'] = list(sup_qids)
            state['recent_directed_quote_ids'] = list(sup_qids)
            state['recent_directed_quote_turn'] = state.get('turn_seq', 0)
            if seg_rec is not None:
                seg_rec.speech_act = 'SUPPLEMENT_ONLY'
                seg_rec.target_refs.extend(sup_qids)
                seg_rec.written_fields.append('quote_side')
                seg_rec.add_consumed(0, len(seg_text_base), 'direction', side_norm)
            if 'MODIFY' not in intents:
                intents.append('MODIFY')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"补充前序报价 ({len(sup_qids)}笔) 方向为 {side_norm}"))
            return None
    return {
        'raw_ln': raw_ln,
        'direction': direction,
        'is_sent': is_sent,
        'line_message': line_message,
        'ln': ln,
        'seg_rec': seg_rec,
        'seg_text_base': seg_text_base,
        'availability': availability,
        'line_has_pending_ask': line_has_pending_ask,
        'line_had_conditional_stripped': line_had_conditional_stripped,
        'ln_work': ln_work,
        'refused_spans': refused_spans,
        'forced_ack_confirm': forced_ack_confirm,
    }
