"""现券上下文引擎：口语解析逐行阶段 B（言语行为与 B1~B5 拍板确认引擎）。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        CONDITIONAL_RE, HOLD_FIRM_RE, _OFFER_PRICE_KEYS, _matches_anchor, _strip_confirm_decor,
        parse_single_volume,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _align_accepted_price, _alloc_id, _bond_key, _business_date, _closed_quote_ids,
        _deal_bond_same, _deal_by_id, _deal_on_message_day, _enrich_inquiry_bid_ofr_highlight,
        _field_anchor_key, _inquiry_by_id, _inquiry_has_deal, _is_focus_closed,
        _is_group_third_party_cross_match, _link_message_entity, _live_deals, _match_explicit_bonds_in_text,
        _mentioned_order, _mentioned_terms, _message_epoch_hours, _num_close, _pop_to_live, _set_focus,
    )
    from huaxia.spot_context.reference_ctx import (
        _classify_speech_act, _flag_our_direction_conflict, _lot_is_referenced, _remember_direction_conflict,
    )
    from huaxia.spot_context.inquiry_ops import _pending_batch, _record_amendment
    from huaxia.spot_context.quote_ops import (
        _accept_counter_terms, _blocked_price_leg, _open_or_update_inquiry_from_sent_quote,
        _resolve_target_context, _take_quote_group,
    )
    from huaxia.spot_context.deal_ops import _emit_oral_done_deal, _gvn_accepts_our_single_bid
    from huaxia.spot_context.collective_ops import _align_oral_done
    from huaxia.spot_context.utterance_prelude import _utterance_reject_confirmation

def _utterance_line_confirm(uctx: dict, lctx: dict) -> bool:
    """口语解析逐行阶段 B：言语行为分类、否定/站稳/过场门闩与 B1~B5 拍板确认引擎。"""
    state = uctx['state']
    message = uctx['message']
    mid = uctx['mid']
    identity_profile = uctx['identity_profile']
    reference = uctx['reference']
    refs = uctx['refs']
    referenced = uctx['referenced']
    rep = uctx['rep']
    speech_act_hints = uctx['speech_act_hints']
    constrained = uctx['constrained']
    take_action = uctx['take_action']
    take_size = uctx['take_size']
    accepted_limit = uctx['accepted_limit']
    has_formatted_quote = uctx['has_formatted_quote']
    ack_ruling = uctx['ack_ruling']
    ack_src = uctx['ack_src']
    amendment_results = uctx['amendment_results']
    deal_results = uctx['deal_results']
    current_items = uctx['current_items']
    intents = uctx['intents']
    issues = uctx['issues']
    attribution_records = uctx['attribution_records']
    target_inquiry_ids = uctx['target_inquiry_ids']
    target_quote_ids = uctx['target_quote_ids']
    gate_reasons = uctx['gate_reasons']
    raw_ln = lctx['raw_ln']
    direction = lctx['direction']
    is_sent = lctx['is_sent']
    line_message = lctx['line_message']
    ln = lctx['ln']
    seg_rec = lctx['seg_rec']
    seg_text_base = lctx['seg_text_base']
    line_had_conditional_stripped = lctx['line_had_conditional_stripped']
    refused_spans = lctx['refused_spans']
    forced_ack_confirm = lctx['forced_ack_confirm']
    # === R7: B1~B5 拍板确认引擎、STAND_FIRM（「不动了」回退）、否定门闩、过场语与 F-B 言语行为提示注入 ===
    act_kind, act_sub, act_vol = _classify_speech_act(ln, is_sent)
    if constrained and take_action:
        act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B1', take_size
    elif constrained and act_sub == 'B5' and act_vol is None:
        act_vol = accepted_limit
    singular = is_sent and re.match(
        r'^(?:我们?\s*)?(?:这|那)(?:个|只|支|笔|张)[，,\s]*(?:我们?\s*)?(?:就\s*)?', ln
    )
    if singular and act_kind is None:
        action = _classify_speech_act(ln[singular.end():], True)
        if action[1] in ('B1', 'B2'):
            act_kind, act_sub, act_vol = action
    if (singular and not message.get('target_quote_id')
            and (act_sub in ('B1', 'B2') or re.search(r'给我|给你|点|拿|要|收', ln))
            and not _match_explicit_bonds_in_text(state, ln)[0]):
        # 即使带量，单数指代也不能默认为整组或最后一档。
        anchor = next((q for q in reversed(state['quotes']) if q['quote_id'] == state.get('focus_quote_id')), None)
        batch = [
            q for q in state['quotes'] if q.get('status') == 'active'
            and (_lot_is_referenced(q, refs) if referenced else
                 anchor and q.get('source_message_id') == anchor.get('source_message_id'))
        ]
        if len(batch) > 1 and (referenced or not any(
            not _is_focus_closed(state, i) and i.get('updated_turn_seq', 0) > state.get('focus_quote_turn', 0)
            for i in _active_inquiries(state)
        )):
            issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_TARGET'})
            gate_reasons.append('NO_TARGET')
            if rep is not None:
                rep.mark_ambiguous([q['quote_id'] for q in batch])
            intents.append('ACK')
            return True
    if forced_ack_confirm and act_kind != 'PURE_CONFIRM':
        act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B4', None
    # 铁律：任何贴格式化行情报价的消息绝不可能是成交（禁止 B5 口头 done 在带格式化行情消息上触发成交）
    if has_formatted_quote and act_kind == 'PURE_CONFIRM' and act_sub == 'B5':
        act_kind, act_sub, act_vol = None, None, None
    # 条件句门闩：本行含条件词或已剥离条件从句时，禁止进入 B1-B5 拍板/口头成交。
    if act_kind == 'PURE_CONFIRM' and (line_had_conditional_stripped or CONDITIONAL_RE.search(seg_text_base)):
        gate_reasons.append('CONDITIONAL')
        if rep is not None:
            rep.gate('CONDITIONAL', speech_act='HOLD_CHAT')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        attribution_records.append(('NONE', '条件句不触发拍板或口头成交'))
        return True
    active_hint = speech_act_hints.get(seg_rec.segment_id) if (
        seg_rec is not None and speech_act_hints and not refused_spans and not line_had_conditional_stripped
    ) else None
    if active_hint is not None and act_kind is not None:
        if rep is not None:
            rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NOT_UNKNOWN_ACT')
        active_hint = None
    if act_kind is None and active_hint is not None:
        h_label = str(active_hint.get('label') or '')
        if active_hint.get('negated') or active_hint.get('conditional') or active_hint.get('question'):
            if rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NEGATION_GUARD')
            active_hint = None
        elif h_label in ('PURE_CONFIRM', 'PARTIAL_CONFIRM') and re.search(r'\d', ln) and re.search(
            r'(?<![A-Za-z])(?:done|tkn|taken|gvn|given)(?![A-Za-z])|(?<![市场最新昨日今日二级中介外围同业未没不])成交', ln, re.I
        ):
            # 带价量且自带成交词（done/tkn/gvn/成交）的行由规则的「量价 + 成交尾」路径确定性处理（含生成成交单），
            # 模型确认提示不得把它改走 B4 光确认路径（会丢掉本行价量与成交单）
            if rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:RULE_DEAL_PATH')
            active_hint = None
        elif h_label in ('PURE_CONFIRM', 'PARTIAL_CONFIRM'):
            act_kind, act_sub, act_vol = 'PURE_CONFIRM', 'B4', None
        elif h_label == 'STAND_FIRM':
            act_kind, act_sub, act_vol = 'STAND_FIRM', None, None
        elif h_label == 'QUESTION':
            act_kind, act_sub, act_vol = 'QUESTION_HINT', None, None
        elif h_label == 'HOLD_CHAT':
            act_kind, act_sub, act_vol = 'HOLD_CHAT', None, None

    if act_kind == 'QUESTION_HINT':
        gate_reasons.append('QUESTION')
        if rep is not None:
            rep.gate('QUESTION', speech_act='QUESTION')
            if active_hint is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        return True

    if act_kind == 'NEGATION':
        gate_reasons.append('NEGATION')
        if rep is not None:
            rep.gate('NEGATION', speech_act='HOLD_CHAT')
        if 'CHAT' not in intents:
            intents.append('CHAT')
        # 我方否定自己先前的成交意向（如「拿」之后「这个不在库 拿不了」）：尚未成交的待成交询价退回议价中，价量不动
        if is_sent and re.search(r'(?:拿|要|点|收|给|做)不了|不(?:要|拿|点|收)(?!不)|算了', ln):
            neg_inq = _inquiry_by_id(state, state.get('focus_inquiry_id'))
            if (
                neg_inq is not None
                and neg_inq.get('status') == 'matched'
                and not neg_inq.get('deal_locked')
                and not _inquiry_has_deal(state, neg_inq)
            ):
                nf = neg_inq['fields']
                has_cnt = nf.get('counter_yield_pct') is not None or nf.get('counter_volume_wan') is not None
                neg_inq['status'] = 'negotiating' if has_cnt else 'inquiring'
                neg_inq['version'] += 1
                neg_inq['updated_message_id'] = mid
                target_inquiry_ids.append(neg_inq['inquiry_id'])
                _link_message_entity(state, mid, neg_inq['inquiry_id'])
                attribution_records.append(('L5_TEMPORAL_FOCUS', f"我方否定先前的成交意向，询价 {neg_inq['inquiry_id']} 退回议价中（价量不动）"))
        attribution_records.append(('NONE', f"否定句门闩不改价量：{ln[:60]}"))
        return True

    if act_kind == 'STAND_FIRM':
        sf_ancs, sf_spans = _match_explicit_bonds_in_text(state, ln)
        sf_cands: list[str] = []
        sf_inq, _sf_anc, sf_lvl, sf_rsn = _resolve_target_context(
            state, message, ln, sf_ancs, [], [], reference=reference, cand_out=sf_cands
        )
        if seg_rec is not None:
            seg_rec.speech_act = 'STAND_FIRM'
            seg_rec.candidate_refs = list(sf_cands)
            for sa, sb in sf_spans:
                pos_s = seg_text_base.find(ln[sa:sb])
                if pos_s >= 0:
                    seg_rec.add_consumed(pos_s, pos_s + (sb - sa), 'bond_name', ln[sa:sb])
            m_hf = HOLD_FIRM_RE.search(seg_text_base)
            if m_hf:
                seg_rec.add_consumed(*m_hf.span(), 'hold', m_hf.group(0))
        if (
            not is_sent
            and sf_inq is not None
            and sf_inq.get('firm_counter_yield_pct') is not None
            and sf_inq['fields'].get('counter_yield_pct') != sf_inq.get('firm_counter_yield_pct')
        ):
            before_sf = copy.deepcopy(sf_inq['fields'])
            sf_inq['fields']['counter_yield_pct'] = sf_inq['firm_counter_yield_pct']
            sf_inq['last_proposer'] = 'counter'
            _enrich_inquiry_bid_ofr_highlight(sf_inq)
            sf_inq['version'] += 1
            sf_inq['updated_message_id'] = mid
            sf_inq['updated_turn_seq'] = state.get('turn_seq', 0)
            if mid not in sf_inq['source_message_ids']:
                sf_inq['source_message_ids'].append(mid)
            _record_amendment(
                state,
                amendment_results,
                target_type='inquiry',
                entity=sf_inq,
                before_fields=before_sf,
                after_fields=sf_inq['fields'],
                attribution_level=sf_lvl,
                raw_tokens={'counter_yield_pct': (ln, 'STAND_FIRM_ROLLBACK')},
                message_id=mid,
            )
            current_items.append(copy.deepcopy(sf_inq))
            _set_focus(state, sf_inq['inquiry_id'])
            target_inquiry_ids.append(sf_inq['inquiry_id'])
            _link_message_entity(state, mid, sf_inq['inquiry_id'])
            attribution_records.append((sf_lvl, f"对手坚持原盘口，回退对手收益率至 {sf_inq['firm_counter_yield_pct']}%"))
            if seg_rec is not None:
                seg_rec.target_refs.append(sf_inq['inquiry_id'])
                seg_rec.written_fields.append('counter_yield_pct')
                seg_rec.last_proposer = 'counter'
            if active_hint is not None and rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'COUNTER_QUOTE' not in intents:
                intents.append('COUNTER_QUOTE')
        else:
            gate_reasons.append('STAND_FIRM_NO_NUMBER')
            if rep is not None:
                rep.gate('STAND_FIRM_NO_NUMBER', speech_act='STAND_FIRM')
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:NO_ROLLBACK_TARGET')
            if sf_inq is not None:
                _set_focus(state, sf_inq['inquiry_id'])
                target_inquiry_ids.append(sf_inq['inquiry_id'])
                attribution_records.append((sf_lvl, sf_rsn))
            if 'CHAT' not in intents:
                intents.append('CHAT')
        return True

    if act_kind == 'HOLD_CHAT':
        if rep is not None:
            rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
            if active_hint is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
        if 'ACK' not in intents:
            intents.append('ACK')
        live_fid = _pop_to_live(state)
        if live_fid:
            if not is_sent and re.fullmatch(r'(?:问|去问|我问问|我继续问)', _strip_confirm_decor(ln)):
                finq_ask = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == live_fid), None)
                if finq_ask is not None:
                    finq_ask['has_pending_ask'] = True
            target_inquiry_ids.append(live_fid)
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
        return True

    if act_kind == 'PURE_CONFIRM':
        cf_ancs, _ = _match_explicit_bonds_in_text(state, ln)
        # 批量跟进拍板 1：上一轮对方刚通过 "ofr"/"bid" 批量激活多笔行情（如 case39 5笔），本轮我方无特指单券直接说 "要"/"给我吧"/"点吧"
        dir_batch_qids = list(state.get('recent_directed_quote_ids') or [])
        if (
            is_sent
            and act_sub in ('B1', 'B2')
            and not singular
            and not cf_ancs
            and not referenced
            and len(dir_batch_qids) >= 2
            and int(state.get('recent_directed_quote_turn') or 0) == state.get('turn_seq', 0) - 1
        ):
            pref_d = 'ofr' if act_sub == 'B2' else 'bid'
            directed = [q for q in state['quotes'] if q['quote_id'] in dir_batch_qids and q['status'] == 'active']
            if not _take_quote_group(state, directed, message, pref_d, current_items, target_inquiry_ids, target_quote_ids, issues):
                gate_reasons.append('NO_TARGET')
                intents.append('ACK')
                return True
            if seg_rec is not None:
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.extend(target_inquiry_ids)
                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
            if 'MATCH_CONFIRM' not in intents:
                intents.append('MATCH_CONFIRM')
            attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量拍板承接前序 {len(target_inquiry_ids)} 笔报价"))
            return True

        # 批量跟进拍板 2：当前存在同一批拍板的多笔活跃询价（如 case39 5笔 / case24 3笔），紧接无特指单券的 "好" (B4) 或 "done" (B5)
        # 若纯应答语已通过指定标的回溯到唯一询价（ack_ruling[2]），不再误按整批拍板。
        if not constrained and not cf_ancs and act_sub in ('B4', 'B5') and not message.get('target_quote_id') and not (ack_ruling is not None and ack_ruling[2]):
            batch_inqs = _pending_batch(state, refs, referenced)
            if len(batch_inqs) >= 2:
                if act_vol is not None:
                    issues.append({'message_id': mid, 'code': 'AMBIGUOUS_BATCH_VOLUME'})
                    gate_reasons.append('NO_TARGET')
                    intents.append('ACK')
                    return True
                speaker_tag_b = 'our' if is_sent else 'counter'
                if act_sub == 'B4':
                    if (message.get('conversation_type') != 'group'
                            and all(bi.get('last_proposer') not in (None, speaker_tag_b)
                                    and bi['fields'].get('our_direction_source') != 'default_bid'
                                    for bi in batch_inqs)):
                        for bi in batch_inqs:
                            bf = bi['fields']
                            if is_sent:
                                if bf.get('counter_yield_pct') is not None:
                                    bf['yield_pct'] = bf['counter_yield_pct']
                                if bf.get('counter_volume_wan') is not None and bf.get('volume_wan') is None:
                                    bf['volume_wan'] = bf['counter_volume_wan']
                            else:
                                if bf.get('yield_pct') is not None:
                                    bf['counter_yield_pct'] = bf['yield_pct']
                                if bf.get('volume_wan') is not None and bf.get('counter_volume_wan') is None:
                                    bf['counter_volume_wan'] = bf['volume_wan']
                            bi['status'] = 'matched'
                            bi['last_proposer'] = speaker_tag_b
                            bi['version'] += 1
                            bi['updated_message_id'] = mid
                            bi['updated_turn_seq'] = state.get('turn_seq', 0)
                            if mid not in bi['source_message_ids']:
                                bi['source_message_ids'].append(mid)
                            _enrich_inquiry_bid_ofr_highlight(bi)
                            current_items.append(copy.deepcopy(bi))
                            target_inquiry_ids.append(bi['inquiry_id'])
                            _link_message_entity(state, mid, bi['inquiry_id'])
                        if seg_rec is not None:
                            seg_rec.speech_act = 'PURE_CONFIRM'
                            seg_rec.target_refs.extend(target_inquiry_ids)
                            seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                        if 'MATCH_CONFIRM' not in intents:
                            intents.append('MATCH_CONFIRM')
                        attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量确认 {len(batch_inqs)} 笔询价"))
                        return True
                elif (act_sub == 'B5' and deal_results is not None and not deal_results
                      and message.get('conversation_type') != 'group'
                      and all((bi.get('last_proposer') not in (None, speaker_tag_b)
                               or any(bi['fields'].get(('counter_' if is_sent else '') + k) is not None for k in _OFFER_PRICE_KEYS))
                              and bi['fields'].get('our_direction') in ('bid', 'ofr')
                              and bi['fields'].get('our_direction_source') != 'default_bid'
                              for bi in batch_inqs)):
                    for bi in batch_inqs:
                        anc_k_b = _field_anchor_key(state, bi['fields'])
                        anc_b = state['bond_anchors'].get(anc_k_b) if anc_k_b else None
                        _emit_oral_done_deal(
                            state,
                            bi,
                            anc_b,
                            message,
                            deal_results,
                            current_items,
                            raw_ln,
                            explicit_volume_wan=act_vol,
                        )
                        bi.pop('has_pending_ask', None)
                        current_items.append(copy.deepcopy(bi))
                        target_inquiry_ids.append(bi['inquiry_id'])
                        _link_message_entity(state, mid, bi['inquiry_id'])
                    state['recent_batch_inquiry_ids'] = []
                    if seg_rec is not None:
                        seg_rec.speech_act = 'PURE_CONFIRM'
                        seg_rec.target_refs.extend(target_inquiry_ids)
                        seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
                    if 'MATCH_CONFIRM' not in intents:
                        intents.append('MATCH_CONFIRM')
                    attribution_records.append(('L5_TEMPORAL_FOCUS', f"批量口头成交 {len(batch_inqs)} 笔询价"))
                    return True
        if cf_ancs or referenced:
            state['recent_batch_inquiry_ids'] = []
            state['recent_directed_quote_ids'] = []
        cf_cands: list[str] = []
        inq, anc, lvl, rsn = _resolve_target_context(
            state, line_message, ln, cf_ancs, [], [], reference=reference, cand_out=cf_cands
        )
        if constrained:
            active_hint = None
        if active_hint is not None and active_hint.get('target_ref'):
            href = str(active_hint['target_ref'])
            if cf_cands and href not in cf_cands:
                if rep is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
                if 'ACK' not in intents:
                    intents.append('ACK')
                return True
            hinq = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == href), None)
            if hinq is not None:
                inq = hinq
        speaker_tag = 'our' if is_sent else 'counter'
        # 跨券插话后的无引用拍板归属修正（如 R159-R163：我方询 A 且对手已报 A 盘口待我方确认，我方刚插发新券 B 尚无任何对手报价，紧接无券名无引用说 "这个要" / "给我吧"）：
        # 若 L5 栈顶询价是我方刚单方面挂出、对手尚无任何盘口的空对峙单，优先回切到焦点栈内最近一笔『对手已出有效盘口待我方确认』的在谈询价。
        if (
            lvl == 'L5_TEMPORAL_FOCUS'
            and inq is not None
            and (active_hint is None or not active_hint.get('target_ref'))
            and is_sent
            and act_sub in ('B1', 'B2', 'B4')
        ):
            top_f = inq['fields']
            top_cnt_empty = (
                top_f.get('counter_yield_pct') is None
                and top_f.get('counter_volume_wan') is None
                and top_f.get('counter_net_price') is None
                and top_f.get('counter_full_price') is None
            )
            if top_cnt_empty and inq.get('last_proposer') == 'our' and (anc is None or anc.get('book_source') != 'received'):
                req_dir = 'ofr' if act_sub == 'B2' else ('bid' if act_sub == 'B1' else None)
                by_iid = {i['inquiry_id']: i for i in _active_inquiries(state)}
                for cand_iid in reversed(state.get('focus_inquiry_stack') or []):
                    if cand_iid == inq['inquiry_id'] or cand_iid not in by_iid:
                        continue
                    alt_i = by_iid[cand_iid]
                    alt_f = alt_i['fields']
                    alt_has_cnt = (
                        alt_f.get('counter_yield_pct') is not None
                        or alt_f.get('counter_volume_wan') is not None
                        or alt_f.get('counter_net_price') is not None
                        or alt_f.get('counter_full_price') is not None
                    )
                    if not alt_has_cnt or alt_i.get('last_proposer') == 'our':
                        continue
                    if req_dir and alt_f.get('our_direction') not in (None, '', req_dir):
                        continue
                    inq = alt_i
                    alt_ak = _field_anchor_key(state, alt_f)
                    anc = state['bond_anchors'].get(alt_ak) if alt_ak else None
                    rsn = f"跳过对手未响应的新挂单，归属对手已出盘口待确认的在谈询价 {inq['inquiry_id']}"
                    break
        # 应答语确认的是最近上文那句成交意向：上文只关联了唯一一张在谈询价时，确认对象就是它
        if forced_ack_confirm and not refs and ack_ruling is not None and ack_ruling[2]:
            ctx_inq = _inquiry_by_id(state, ack_ruling[2])
            if ctx_inq is not None and ctx_inq.get('status') not in ('filled',):
                inq = ctx_inq
                ctx_ak = _field_anchor_key(state, ctx_inq['fields'])
                anc = state['bond_anchors'].get(ctx_ak) if ctx_ak else anc
                lvl = 'L5_TEMPORAL_FOCUS'
                rsn = f"应答语确认上文成交意向所指询价 {ctx_inq['inquiry_id']}"
        # DIR-P0-3：群聊中两段不同外部发言人的 received 消息（无我方参与且未点名本方机构），禁止拍板撮合为我方成交
        if _is_group_third_party_cross_match(state, line_message, inq, anc, raw_ln, identity_profile):
            gate_reasons.append('GROUP_THIRD_PARTY')
            if rep is not None:
                rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
            if 'CHAT' not in intents:
                intents.append('CHAT')
            attribution_records.append(('NONE', '群聊外部第三方之间交互且无本方参与，不撮合为本方成交'))
            return True
        if refs and inq and _is_focus_closed(state, inq) and act_sub != 'B5':
            gate_reasons.append('DEAL_LOCKED')
            if 'ACK' not in intents:
                intents.append('ACK')
            return True
        # B4 门控：last_proposer 不能是当前发言方，且对方已有有效报价或报量；否则降级为 ACK（零副作用）。
        # RULE-P1-4：若纯应答语命中对方发出的成交意向（含疑问式「还要吗？」被 QUESTION 门控未改 last_proposer），
        # 且目标询价已有有效价格与方向，则允许 B4 确认成交。
        forced_ack_from_opp_deal_intent = bool(
            forced_ack_confirm
            and isinstance(ack_src, dict)
            and ack_src.get('message_direction') in ('sent', 'received')
            and ack_src.get('message_direction') != direction
        )
        if act_sub == 'B4':
            opp_has_offer = False
            opp_ack_confirm_ok = False
            if inq is not None:
                inf = inq['fields']
                opp_has_offer = (
                    (inf.get('counter_yield_pct') is not None or inf.get('counter_volume_wan') is not None)
                    if is_sent
                    else (inf.get('yield_pct') is not None or inf.get('volume_wan') is not None)
                )
                if (forced_ack_from_opp_deal_intent and ack_ruling[2] == inq['inquiry_id']
                        and inq.get('status') == 'matched' and not inq.get('deal_locked')
                        and inq.get('updated_message_id') == ack_src.get('message_id')
                        and _business_date(ack_src) == _business_date(message) and not opp_has_offer):
                    # 尚无本日价量，仅记录异方明确应答，不能据此承接昨日盘口或直接核量。
                    inq['unpriced_ack_message_id'] = mid
                    inq['unpriced_proposal_message_id'] = ack_src['message_id']
                    inq['unpriced_ack_version'] = inq['version']
                opp_ack_confirm_ok = bool(
                    forced_ack_from_opp_deal_intent
                    and not inq.get('deal_locked')
                    and inf.get('our_direction') in ('bid', 'ofr')
                    and inf.get('our_direction_source') != 'default_bid'
                    and any(
                        inf.get(k) is not None
                        for k in ('yield_pct', 'net_price', 'full_price', 'counter_yield_pct', 'counter_net_price', 'counter_full_price')
                    )
                )
            if (inq is None
                    or inq['fields'].get('our_direction_source') == 'default_bid'
                    or (not opp_ack_confirm_ok and (inq.get('last_proposer') in (None, speaker_tag) or not opp_has_offer))):
                if rep is not None:
                    rep.gate('HOLD_CHAT', speech_act='HOLD_CHAT')
                    seg_rec.add_consumed(0, len(seg_text_base), 'hold', seg_text_base)
                    if active_hint is not None:
                        rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:B4_GATE')
                if 'ACK' not in intents:
                    intents.append('ACK')
                live_fid = _pop_to_live(state)
                if live_fid:
                    target_inquiry_ids.append(live_fid)
                    attribution_records.append(('L5_TEMPORAL_FOCUS', f"确认回复关联焦点询价 {live_fid}"))
                return True

        already_filled_by_ticket = False
        recent_ticket_deal = None
        newly_created_from_quote = False
        if act_sub == 'B5' and not cf_ancs and not referenced and act_vol is None:
            # 一个独立成交回执紧跟口头复诵。不能因为同券另有只报了价的未完成询价，
            # 就在那个询价的旧价格上再建一笔无量成交，也不能冲减那张询价的量。
            mids = state.get('seen_message_ids') or []
            prior = [
                d for d in _live_deals(state)
                if len(mids) >= 2 and d.get('source_message_id') == mids[-2]
                and d.get('confirmation_stage') == 'broker_ticket'
            ]
            if len(prior) > 1:
                # 一句无量确认不能在数张回单中任选一张，也不能改写最后一笔的来源。
                intents.append('ACK')
                attribution_records.append(('NONE', '前一条有多笔成交，未指定其中一笔'))
                return True
            if len(prior) == 1 and not prior[0].get('inquiry_id') and not deal_results:
                d = prior[0]
                fields = (inq or {}).get('fields') or {}
                if inq is None or (
                    _deal_bond_same(fields, d['fields'])
                    and fields.get('our_direction') == d['fields'].get('our_direction')
                    and fields.get('volume_wan') is None and fields.get('counter_volume_wan') is None
                ):
                    if deal_results is not None:
                        deal_results.append(copy.deepcopy(d))
                    current_items.append(copy.deepcopy(d))
                    _link_message_entity(state, mid, d['deal_id'])
                    intents.append('MATCH_CONFIRM')
                    attribution_records.append(('L5_TEMPORAL_FOCUS', '复诵上一条独立成交回执'))
                    if seg_rec is not None:
                        seg_rec.speech_act = 'PURE_CONFIRM'
                        seg_rec.target_refs.append(d['deal_id'])
                    return True
        if (act_sub == 'B5' and not cf_ancs and not referenced
                and state.get('last_closed_stage') == 'broker_ticket'):
            last_cid = state.get('last_closed_inquiry_id')
            last_did = state.get('last_closed_deal_id')
            ticket = _deal_by_id(state, last_did)
            closed_inq = _inquiry_by_id(state, last_cid)
            gap = state.get('turn_seq', 0) - (state.get('last_closed_turn_seq') or 0)
            # 正式单与复诵之间可能单独重复报量。只有同一发送方、同量且没有新动作才可跨过该轮。
            repeated = False
            if ticket and gap == 2 and inq is None:
                prior_mid = state['seen_message_ids'][-2]
                prev = state.get('sources', {}).get(prior_mid) or {}
                repeated = (
                    prev.get('sender_id') == message.get('sender_id')
                    and _num_close(parse_single_volume(str(prev.get('raw_text') or '').strip()),
                                   ticket['fields'].get('volume_wan'))
                )
            if (closed_inq and ticket and (gap == 1 or repeated)
                    and (act_vol is None or _num_close(act_vol, ticket['fields'].get('volume_wan')))):
                inq = closed_inq
                recent_ticket_deal = ticket
                already_filled_by_ticket = True
                lvl = 'L5_TEMPORAL_FOCUS'
                rsn = f"复诵确认上一轮正式成交单 {last_did}"
        if inq is None and anc is not None and act_sub == 'B5':
            filled_inq = next(
                (
                    x for x in reversed(state['inquiries'])
                    if x.get('status') in ('filled', 'partial_filled', 'matched')
                    and _matches_anchor(x, anc)
                ),
                None,
            )
            if filled_inq is not None:
                inq = filled_inq
                already_filled_by_ticket = (filled_inq.get('status') == 'filled')
        if (
            anc is not None
            and not already_filled_by_ticket
            and act_sub in ('B1', 'B2', 'B3_TKN', 'B3_GVN', 'B4', 'B5', 'BROKER_HIT')
        ):
            last_book = next(
                (q for q in reversed(state['quotes']) if q['quote_id'] == anc.get('last_quote_id')), None
            )
            inf = (inq or {}).get('fields') or {}
            side = (
                'bid'
                if act_sub in ('B2', 'B3_TKN') or (act_sub in ('B4', 'B5') and inf.get('our_direction') == 'ofr')
                else 'ofr'
            )
            has_fresh = any(
                inf.get(t) is not None for t in ('counter_yield_pct', 'counter_net_price', 'counter_full_price')
            )
            if not has_fresh and _blocked_price_leg(last_book, side, issues):
                gate_reasons.append('NO_TARGET')
                if not intents:
                    intents.append('ACK')
                return True
        if inq is None and anc is not None and ((is_sent and act_sub in ('B1', 'B2')) or (not is_sent and act_sub in ('B3_TKN', 'B3_GVN'))):
            last_q = next((q for q in reversed(state['quotes']) if q['quote_id'] == anc.get('last_quote_id')), None)
            if is_sent and anc.get('mention_source') and anc['mention_source'] != mid:
                terms = _mentioned_terms(state, anc)
                if terms:
                    last_q = _mentioned_order(anc['mention_source'], terms)
            if last_q is not None:
                if is_sent:
                    pref_dir = 'ofr' if act_sub == 'B2' else 'bid'
                else:
                    # 对方 tkn(对方要) => 我方卖 ofr；对方 gvn(对方给) => 我方买 bid
                    pref_dir = 'ofr' if act_sub == 'B3_TKN' else 'bid'
                inq = _open_or_update_inquiry_from_sent_quote(
                    state,
                    last_q,
                    line_message,
                    current_items,
                    preferred_direction=pref_dir,
                    append_to_current=False,
                )
                newly_created_from_quote = inq is not None and inq.get('created_message_id') == mid

        if inq is None:
            # P1-01a: 成交阶段已经结束后，无量价的「要 / tkn / taken / 继续要」记为同债券 bid 新询价单（不复制旧成交价量）
            post_deal_reopen_dir = None
            if (act_vol is None and not re.search(r'\d', ln)
                    and ((is_sent and act_sub in ('B1', 'B2')) or (not is_sent and act_sub in ('B3_TKN', 'B3_GVN')))):
                if is_sent:
                    post_deal_reopen_dir = 'bid' if act_sub == 'B1' else 'ofr'
                else:
                    post_deal_reopen_dir = 'ofr' if act_sub == 'B3_TKN' else 'bid'
            if post_deal_reopen_dir is not None:
                live_day_deals = [d for d in _live_deals(state) if _deal_on_message_day(state, d, line_message)]
                open_inqs_now = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)]
                reopen_fields = None
                if anc is not None and any(
                    _deal_bond_same(d.get('fields') or {}, anc) for d in live_day_deals
                ):
                    reopen_fields = {
                        'bond_code': anc.get('bond_code'),
                        'market': anc.get('market'),
                        'bond_name': anc.get('bond_name'),
                        'tenor_raw': anc.get('tenor_raw'),
                    }
                elif not open_inqs_now and live_day_deals:
                    unique_deal_bkeys = {
                        _bond_key((d.get('fields') or {}).get('bond_code'), (d.get('fields') or {}).get('bond_name'))
                        for d in live_day_deals
                    }
                    if len(unique_deal_bkeys) == 1:
                        df0 = live_day_deals[-1].get('fields') or {}
                        reopen_fields = {
                            'bond_code': df0.get('bond_code'),
                            'market': df0.get('market'),
                            'bond_name': df0.get('bond_name'),
                            'tenor_raw': df0.get('tenor_raw'),
                        }
                if reopen_fields and (reopen_fields.get('bond_code') or reopen_fields.get('bond_name')):
                    new_iid = _alloc_id(state, 'inquiry', 'si')
                    reopen_day = _business_date(message)
                    new_inq = {
                        'inquiry_id': new_iid,
                        'business_quote_id': 'sqi-' + new_iid.split('-', 1)[1],
                        'entity_type': 'inquiry',
                        'version': 1,
                        'status': 'inquiring',
                        'business_date': reopen_day if reopen_day != '1970-01-01' else state.get('business_date', '1970-01-01'),
                        'created_message_id': mid,
                        'updated_message_id': mid,
                        'created_turn_seq': state.get('turn_seq', 0),
                        'updated_turn_seq': state.get('turn_seq', 0),
                        'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                        'source_message_ids': [mid],
                        'related_quote_ids': [],
                        'created_by_our': is_sent,
                        'our_participated': is_sent,
                        'counterparty_sender_id': None if is_sent else line_message.get('sender_id'),
                        'last_proposer': 'our' if is_sent else 'counter',
                        'last_vol_proposer': None,
                        'firm_counter_yield_pct': None,
                        'fields': {
                            'bond_code': reopen_fields.get('bond_code'),
                            'market': reopen_fields.get('market'),
                            'bond_name': reopen_fields.get('bond_name'),
                            'tenor_raw': reopen_fields.get('tenor_raw'),
                            'our_direction': post_deal_reopen_dir,
                            'yield_pct': None,
                            'volume_wan': None,
                            'counter_yield_pct': None,
                            'counter_volume_wan': None,
                            'filled_volume_wan': 0.0,
                            'remaining_volume_wan': None,
                            'net_price': None,
                            'full_price': None,
                            'counter_net_price': None,
                            'counter_full_price': None,
                            'our_price_form': '收益率',
                            'counter_price_form': '收益率',
                            'exercise_flag': None,
                            'settlement_raw': None,
                            'our_account_raw': None,
                            'account_allocations': [],
                            'counterparty_institution_raw': message.get('counterparty_name'),
                            'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                            'broker_raw': None,
                            'price_notation': 'ABSOLUTE',
                            'raw_price_token': None,
                        },
                    }
                    _enrich_inquiry_bid_ofr_highlight(new_inq)
                    state['inquiries'].append(new_inq)
                    _set_focus(state, new_iid)
                    current_items.append(copy.deepcopy(new_inq))
                    target_inquiry_ids.append(new_iid)
                    _link_message_entity(state, mid, new_iid)
                    if 'NEW_INQUIRY' not in intents:
                        intents.append('NEW_INQUIRY')
                    attribution_records.append(
                        ('L5_TEMPORAL_FOCUS', f"成交后无量价「{ln.strip()[:12]}」开同券 {post_deal_reopen_dir} 新询价 {new_iid}")
                    )
                    return True
            gate_reasons.append('NO_TARGET')
            if rep is not None:
                rep.gate('NO_TARGET', speech_act='PURE_CONFIRM')
                if active_hint is not None:
                    rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), False, 'ignored:TARGET_NOT_CANDIDATE')
            if 'ACK' not in intents:
                intents.append('ACK')
            return True

        if already_filled_by_ticket:
            if recent_ticket_deal is not None and deal_results is not None and not deal_results:
                recent_ticket_deal['updated_message_id'] = mid
                _link_message_entity(state, mid, recent_ticket_deal['deal_id'])
                deal_results.append(copy.deepcopy(recent_ticket_deal))
                current_items.append(copy.deepcopy(recent_ticket_deal))
            current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])
            attribution_records.append((lvl, rsn))
            if seg_rec is not None:
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.append(inq['inquiry_id'])
                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
            if 'MATCH_CONFIRM' not in intents:
                intents.append('MATCH_CONFIRM')
            return True

        if act_sub in ('B5', 'BROKER_HIT', 'B1', 'B2', 'B3_TKN', 'B3_GVN'):
            if _is_focus_closed(state, inq):
                # 重复确认不改已锁定询价的双方原条件，也不额外生成成交。
                gate_reasons.append('DEAL_LOCKED')
                intents.append('ACK')
                return True
            if _utterance_reject_confirmation(uctx, lctx, inq, act_vol, ln, unqualified=not cf_ancs and lvl == 'L5_TEMPORAL_FOCUS',
                                   unpriced_done=act_sub == 'B5'):
                return True

        before_f = copy.deepcopy(inq['fields'])
        f = inq['fields']
        oral_gvn = bool(
            act_sub == 'B3_GVN' and not is_sent and not newly_created_from_quote
            and not issues and not gate_reasons and deal_results is not None and not deal_results
            and _gvn_accepts_our_single_bid(state, inq, line_message)
        )
        if act_sub == 'B5':
            # K5: 口头 done 只生成独立成交单；成交价量一律承接“对方最近一次有效提议”（2026-12-11 口径）：
            # 我方 done = 接受对手提议（我方槽对齐对手价量）；对手 done = 接受我方提议（对手槽对齐我方价量）。
            _align_oral_done(state, inq, is_sent, act_vol)
            if deal_results is not None and not deal_results:
                _emit_oral_done_deal(
                    state,
                    inq,
                    anc,
                    line_message,
                    deal_results,
                    current_items,
                    raw_ln,
                    explicit_volume_wan=act_vol,
                    proposal=before_f,
                )
            inq.pop('has_pending_ask', None)
            current_items.append(copy.deepcopy(inq))
            target_inquiry_ids.append(inq['inquiry_id'])
            _link_message_entity(state, mid, inq['inquiry_id'])
            attribution_records.append((lvl, rsn))
            if seg_rec is not None:
                seg_rec.speech_act = 'PURE_CONFIRM'
                seg_rec.target_refs.append(inq['inquiry_id'])
                seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
            if active_hint is not None and rep is not None:
                rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
            if 'MATCH_CONFIRM' not in intents:
                intents.append('MATCH_CONFIRM')
            return True

        if act_sub == 'BROKER_HIT':
            cy = inq.get('firm_counter_yield_pct') if inq.get('firm_counter_yield_pct') is not None else f.get('counter_yield_pct')
            if cy is None and inq.get('last_proposer') == 'our' and not inq.get('has_pending_ask'):
                # 对手明确拍板才承接已报的本方价。单报量不进入此分支，历史盘口不动。
                cy = f.get('yield_pct')
                if cy is not None:
                    f['counter_price_form'] = f.get('our_price_form') or '收益率'
            if cy is not None:
                f['counter_yield_pct'] = cy
                f['yield_pct'] = cy
            if act_vol is not None:
                f['volume_wan'] = act_vol
                f['counter_volume_wan'] = act_vol
                f['remaining_volume_wan'] = max(0.0, act_vol - (f.get('filled_volume_wan') or 0.0))
            if not inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                inq['counterparty_sender_id'] = line_message.get('sender_id')
            inq['last_proposer'] = 'counter'
        elif is_sent and act_sub in ('B1', 'B2', 'B4'):
            # 我方成交用语隐含方向（给你/出给你/gvn=卖出；给我/要/点/拿/收/tkn=买入，B1 句一律是买入用语）
            # 与我方已明确的方向矛盾时：不拍板、不翻转，记 OUR_DIRECTION_CONFLICT（与对手侧 COUNTER_DIRECTION_CONFLICT 对称）
            our_implied = 'ofr' if act_sub == 'B2' else ('bid' if act_sub == 'B1' else None)
            our_dir_explicit = bool(
                not newly_created_from_quote
                and before_f.get('our_direction_source') != 'default_bid'
                and before_f.get('our_direction') in ('bid', 'ofr')
                and (inq.get('created_by_our') or before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None)
            )
            if our_implied and our_dir_explicit and before_f.get('our_direction') != our_implied:
                _flag_our_direction_conflict(
                    issues, gate_reasons, intents, target_inquiry_ids, attribution_records, rep,
                    mid=mid, inq=inq, our_direction=before_f.get('our_direction'), implied=our_implied, ln=ln, lvl=lvl, state=state,
                )
                return True
            if act_sub == 'B1':
                f['our_direction'] = 'bid'
                f.pop('our_direction_source', None)
                if (not newly_created_from_quote and anc and anc.get('book_source') == 'received'
                        and (before_f.get('our_direction') != 'bid' or (
                            before_f.get('our_direction_source') == 'default_bid'
                            and before_f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                            and before_f['counter_market_quote_id'] == anc.get('last_quote_id')
                            and anc.get('last_quote_id') not in _closed_quote_ids(state)))):
                    dir_flipped = before_f.get('our_direction') == 'ofr'
                    if anc.get('ofr_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                        f['counter_yield_pct'] = anc['ofr_yield_pct']
                    if anc.get('ofr_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                        f['counter_volume_wan'] = anc['ofr_volume_wan']
            elif act_sub == 'B2':
                f['our_direction'] = 'ofr'
                f.pop('our_direction_source', None)
                if not newly_created_from_quote and before_f.get('our_direction') != 'ofr' and anc is not None and anc.get('book_source') == 'received':
                    dir_flipped = before_f.get('our_direction') == 'bid'
                    if anc.get('bid_yield_pct') is not None and (dir_flipped or f.get('counter_yield_pct') is None):
                        f['counter_yield_pct'] = anc['bid_yield_pct']
                    if anc.get('bid_volume_wan') is not None and (dir_flipped or f.get('counter_volume_wan') is None):
                        f['counter_volume_wan'] = anc['bid_volume_wan']
            _accept_counter_terms(inq, newly_created_from_quote)
            if constrained and take_size is not None:
                f['volume_wan'] = take_size
                f['remaining_volume_wan'] = max(0, take_size - (f.get('filled_volume_wan') or 0))
            if act_sub == 'B4' and forced_ack_from_opp_deal_intent:
                if f.get('counter_yield_pct') is None and f.get('yield_pct') is not None:
                    f['counter_yield_pct'] = f['yield_pct']
                    f['counter_price_form'] = f.get('our_price_form') or '收益率'
                if f.get('counter_volume_wan') is None and f.get('volume_wan') is not None:
                    f['counter_volume_wan'] = f['volume_wan']
            inq['our_participated'] = True
        elif not is_sent and act_sub in ('B3', 'B4', 'B3_TKN', 'B3_GVN'):
            # 对方发言不改已有询价的我方方向：只在我方方向尚未由我方明确时才按 tkn/gvn/给你/给我 推导
            gvn_dir = 'ofr' if act_sub == 'B3_TKN' else ('bid' if act_sub == 'B3_GVN' else None)
            # 对手单字“点”可接受本方已有的明确报价；仅在缺少方向证据时用作买入动作词。
            if (act_sub == 'B3' and _strip_confirm_decor(ln) == '点'
                    and (not before_f.get('our_direction') or before_f.get('our_direction_source') == 'default_bid')):
                gvn_dir = 'ofr'
            our_dir_explicit = bool(
                before_f.get('our_direction') in ('bid', 'ofr')
                and before_f.get('our_direction_source') != 'default_bid'
                and (inq.get('created_by_our') or before_f.get('yield_pct') is not None or before_f.get('volume_wan') is not None)
            )
            if gvn_dir and our_dir_explicit and before_f.get('our_direction') != gvn_dir:
                _remember_direction_conflict(state, mid)
                issues.append({
                    'message_id': mid,
                    'code': 'COUNTER_DIRECTION_CONFLICT',
                    'inquiry_id': inq['inquiry_id'],
                    'our_direction': before_f.get('our_direction'),
                    'counter_implied_direction': gvn_dir,
                })
                gate_reasons.append('COUNTER_DIRECTION_CONFLICT')
                if rep is not None:
                    rep.gate('COUNTER_DIRECTION_CONFLICT', speech_act='HOLD_CHAT')
                if 'ACK' not in intents:
                    intents.append('ACK')
                target_inquiry_ids.append(inq['inquiry_id'])
                attribution_records.append((lvl, f"对手「{ln[:12]}」隐含的方向与我方已定方向 {before_f.get('our_direction')} 矛盾：不翻转、不拍板，记风险"))
                return True
            if gvn_dir and not our_dir_explicit:
                f['our_direction'] = gvn_dir
                f.pop('our_direction_source', None)
            # 对手刚发了同券正式盘口又自己确认时，不用旧本方价覆盖其独立有效报价。
            # 保留双方各自的价格，正式回执仍须同券、同方向、同价型匹配。
            prev_ids = state.get('seen_message_ids') or []
            opposite = 'ofr' if f.get('our_direction') == 'bid' else 'bid'
            recent_offer = (
                act_sub == 'B3' and inq.get('last_proposer') == 'counter'
                and len(prev_ids) >= 2 and f.get('counter_market_source_message_id') == prev_ids[-2]
                and inq.get('updated_message_id') == prev_ids[-2]
                and _num_close(f.get('counter_market_' + opposite + '_yield_pct'), f.get('counter_yield_pct'))
                and f.get('counter_market_quote_id') in (inq.get('related_quote_ids') or ())
                and _num_close(inq.get('firm_counter_yield_pct'), f.get('counter_yield_pct'))
                and (state.get('sources', {}).get(prev_ids[-2]) or {}).get('sender_id') == message.get('sender_id')
            )
            if not recent_offer:
                _align_accepted_price(f, from_counter=False)
            if not recent_offer and f.get('volume_wan') is not None and (
                f.get('counter_volume_wan') is None
                or inq.get('last_vol_proposer') == 'our'
            ):
                f['counter_volume_wan'] = f['volume_wan']
                inq['last_vol_proposer'] = 'counter'
            if act_sub == 'B4' and forced_ack_from_opp_deal_intent:
                if f.get('yield_pct') is None and f.get('counter_yield_pct') is not None:
                    f['yield_pct'] = f['counter_yield_pct']
                    f['our_price_form'] = f.get('counter_price_form') or '收益率'
                if f.get('volume_wan') is None and f.get('counter_volume_wan') is not None:
                    f['volume_wan'] = f['counter_volume_wan']
                    f['remaining_volume_wan'] = max(0.0, f['volume_wan'] - (f.get('filled_volume_wan') or 0.0))
            if not inq.get('counterparty_sender_id') and line_message.get('sender_id'):
                inq['counterparty_sender_id'] = line_message.get('sender_id')
            inq['last_proposer'] = 'counter'

        inq['status'] = 'matched'
        inq.pop('has_pending_ask', None)
        _enrich_inquiry_bid_ofr_highlight(inq)
        if not newly_created_from_quote:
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
                after_fields=f,
                attribution_level=lvl,
                raw_tokens={},
                message_id=mid,
            )
        if constrained:
            state['sources'][mid].pop('priced_take_blocked', None)
            state['sources'][mid]['priced_take_confirmed'] = {
                'inquiry_id': inq['inquiry_id'], 'version': inq['version'],
                'accepted_volume_wan': f.get('volume_wan'),
            }
        if oral_gvn:
            _emit_oral_done_deal(
                state, inq, anc, line_message, deal_results, current_items, raw_ln, proposal=before_f,
            )
        else:
            _set_focus(state, inq['inquiry_id'])
        current_items.append(copy.deepcopy(inq))
        target_inquiry_ids.append(inq['inquiry_id'])
        _link_message_entity(state, mid, inq['inquiry_id'])
        attribution_records.append((lvl, rsn))
        if seg_rec is not None:
            seg_rec.speech_act = 'PURE_CONFIRM'
            seg_rec.target_refs.append(inq['inquiry_id'])
            seg_rec.written_fields.extend([k for k in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan') if f.get(k) != before_f.get(k)])
            seg_rec.last_proposer = inq.get('last_proposer')
            seg_rec.add_consumed(0, len(seg_text_base), 'confirm', seg_text_base)
        if active_hint is not None and rep is not None:
            rep.record_hint_result(str(active_hint.get('source_patch_id') or ''), True, 'applied')
        if 'MATCH_CONFIRM' not in intents:
            intents.append('MATCH_CONFIRM')
        return True
    return False
