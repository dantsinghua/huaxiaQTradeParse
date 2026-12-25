"""现券上下文引擎：引文快照重放、程序化执行与 process_spot_message 主入口。"""
from __future__ import annotations

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.spot_context.constants import (
        ACK_CTX_NEGATION_RE, BOND_CODE_FULL_RE, CONDITIONAL_RE, QUESTION_MARKER_RE, RULE_HINTS, SEGMENT_SINK,
        _AMEND_REFUSAL, _AT_TRADE_OFFER, _INDEPENDENT_OFFER, _LOT_ACTION_RE, _PRICE_RISK_TEXT,
        _PRODUCT_CHANGE_RE, _PRODUCT_LABEL_RE, _TICKET_CORRECTION_RE, _TICKET_TRANSFER, _inquiry_matches_bond,
        _mask_market_trades, _norm_bond_name_key, _norm_compare_text, _ticket_has_code, _trade_clause_gate,
        conversation_commit, conversation_fingerprint, conversation_finish_units, conversation_part,
        conversation_plan, enrich_delivery_date_fields, extract_identity_profile, format_deal_price_display,
        is_non_spot_message, message_scope, norm_spot_text, parse_deal_tickets, parse_market_quotes,
        scope_reply, split_code_market, strip_placeholder_noise, withdrawn_receipt_body,
    )
    from huaxia.spot_context.state_helpers import (
        _active_inquiries, _agreement_conflict, _alloc_id, _bond_key, _bond_mention_starts, _build_bond_aliases,
        _business_date, _closed_quote_ids, _deal_bond_same, _deal_by_id, _deal_chain, _deal_on_message_day,
        _default_quote_fields, _detect_direction, _dialog_institution, _dialog_parties, _dialog_signature,
        _enrich_inquiry_bid_ofr_highlight, _expire_stale_inquiries, _extract_new_bond_from_line,
        _field_anchor_key, _find_anchor_key, _inquiry_by_id, _inquiry_on_message_day, _is_focus_closed,
        _link_message_entity, _live_deals, _map_ticket_offsets, _match_explicit_bonds_in_text,
        _message_epoch_hours, _num_close, _opposite_institution_conflict, _party_conflict, _remember_sent_bonds,
        _resolve_effective_message_direction, _sent_bond_anchor, _set_focus, _single_name_evidence,
        _ticket_institutions, _upsert_bond_anchor, initial_spot_state, load_spot_state, validate_spot_message,
    )
    from huaxia.spot_context.reference_ctx import (
        _ReportCtx, _build_reference_context, _complete_counter_bond, _complete_order_name,
        _is_consider_request, _is_pure_ack, _lot_is_referenced, _lot_reference_ids, _priced_deal_statement,
        _quote_reference_conflict, _reply_deals, _reply_targets_deal, _short_neutral_reply, _stale_offer_reply,
    )
    from huaxia.spot_context.inquiry_ops import (
        _deal_term_followup, _is_counter_directed_single_quote, _open_counter_directed_inquiry,
        _same_bond_quote_recap, _short_quote_lots,
    )
    from huaxia.spot_context.quote_ops import (
        _ingest_market_quote, _market_reply_to, _opposite_counter_proposal, _short_form_quote_to_utterance,
        _split_multi_bond_lines, _wrapped_counter_quote, _wrapped_sent_inquiry, is_formatted_market_quote,
    )
    from huaxia.spot_context.amend_ops import (
        _amendment_name_matches, _apply_deal_amendment, _confirm_deal_revision,
        _consume_strict_deal_amend_utterance, _deal_product_dialogue, _deal_products, _map_ticket_parties,
        _product_key, _refresh_deal_results, _seal_prior_deals, _short_amendment_targets_unique,
        _ticket_identity_matches, _ticket_product_prefixes, _unique_amend_deal,
    )
    from huaxia.spot_context.deal_ops import (
        _confirm_ticket_groups, _ingest_deal_ticket, _record_priced_deal, _ticket_groups_at_start,
        _ticket_product_conflict, _ticket_terms_match, _withdraw_deal,
    )
    from huaxia.spot_context.collective_ops import (
        _attach_receipt_allocations, _collective_action, _receipt_details, _receipt_transcript,
        _route_spot_edit, _spot_reference_failure, _turn_matches_name,
    )
    from huaxia.spot_context.utterance_main import _process_utterance_text
    from huaxia.spot_context.compaction import (
        _bound_bond_name, _compact_spot_state, _format_spot_output, _ignore_spot_turn,
    )

def _maybe_replay_reply_snapshot(state: dict, message: dict) -> dict:
    """被引消息不在会话里、且快照涉及的债券在会话中完全未知时，先把快照原文作为前序消息重放建态。

    只在「补齐缺失上下文」时重放：快照涉及的债券只要已在会话中出现，就只把快照当引用依据，绝不改写现有询价。
    """
    snap = message.get('reply_snapshot') if isinstance(message.get('reply_snapshot'), dict) else None
    if not snap:
        return state
    smid = str(snap.get('message_id') or '').strip()
    stext = str(snap.get('raw_text') or '')
    sdir = snap.get('message_direction')
    if (
        not smid
        or not stext.strip()
        or sdir not in ('sent', 'received')
        or snap.get('content_type') == 'image'
        or smid == str(message.get('message_id'))
        or smid in (state.get('seen_message_ids') or [])
        or smid in (state.get('sources') or {})
    ):
        return state
    norm_text = norm_spot_text(stext)
    known, _ = _match_explicit_bonds_in_text(state, norm_text)
    if known:
        return state
    any_new = False
    for ln in norm_text.splitlines():
        code, _, name, _ = _extract_new_bond_from_line(ln)
        if code or name:
            if _find_anchor_key(state, code, name):
                return state
            any_new = True
    if not any_new:
        quotes, _ = parse_market_quotes(norm_text)
        for q in quotes:
            if q.get('bond_code') or q.get('bond_name'):
                if _field_anchor_key(state, q):
                    return state
                any_new = True
    if not any_new:
        return state
    synthetic = {
        'message_id': smid,
        'conversation_id': message['conversation_id'],
        'source_account_id': message.get('source_account_id'),
        'sender_id': None,
        'message_direction': sdir,
        'message_time': snap.get('message_time') or message.get('message_time'),
        'content_type': snap.get('content_type') or 'text',
        'raw_text': stext,
    }
    # CB-8 只读标的与锚点价恢复：快照含成交单或当前消息为正式回单核销时，绝不把未在库的历史快照伪造成可变成交/询价/报价实体。
    scratch = copy.deepcopy(state)
    replayed = process_spot_message(synthetic, scratch)['state']
    snapshot_has_deals = len(replayed.get('deals') or ()) > len(state.get('deals') or ())
    cur_norm = norm_spot_text(str(message.get('raw_text') or ''))
    cur_has_ticket = bool(parse_deal_tickets(cur_norm, message_direction=message.get('message_direction'))[0]) if cur_norm.strip() else False
    if snapshot_has_deals or cur_has_ticket:
        anchors = state.setdefault('bond_anchors', {})
        for akey, aval in (replayed.get('bond_anchors') or {}).items():
            if akey not in anchors and isinstance(aval, dict):
                ro_anchor = {
                    k: copy.deepcopy(aval[k])
                    for k in (
                        'bond_key', 'bond_code', 'bond_name', 'market', 'category', 'aliases',
                        'last_yield_pct', 'bid_yield_pct', 'ofr_yield_pct',
                        'bid_volume_wan', 'ofr_volume_wan', 'quote_side', 'tenor_raw',
                    )
                    if k in aval
                }
                ro_anchor['readonly_snapshot'] = True
                anchors[akey] = ro_anchor
        return state
    src = (replayed.get('sources') or {}).get(smid)
    if isinstance(src, dict):
        src['origin'] = 'reply_snapshot'
    return replayed


def _resolve_inferred_market_codes(state, raw, *, full_raw=None):
    """同市场同一完整简称的唯一在谈询价以新原文券码为准，保护已明确的代码与成交。"""
    pending = [i for i in _active_inquiries(state)
               if i['fields'].get('bond_code_source') == 'master' and not _is_focus_closed(state, i)
               and not i.get('deal_locked') and not i['fields'].get('filled_volume_wan')]
    if not pending:
        return
    def _collect_pairs(text):
        found = {}
        for line in (text or '').splitlines():
            hit = BOND_CODE_FULL_RE.search(line)
            if not hit:
                continue
            code, market = hit[1], hit[2].upper()
            name = _bound_bond_name(line, code, market)
            if name:
                found.setdefault(_norm_bond_name_key(name), set()).add((code, market))
        return found
    pairs = _collect_pairs(raw)
    full_pairs = _collect_pairs(full_raw) if full_raw and full_raw != raw else pairs
    for inquiry in pending:
        fields = inquiry['fields']
        name = _norm_bond_name_key(fields.get('bond_name'))
        if len(pairs.get(name, ())) != 1 or len(full_pairs.get(name, ())) != 1:
            continue
        code, market = next(iter(pairs[name]))
        old = fields.get('bond_code')
        if (not old or fields.get('market') not in (None, '', market)
                or any(d.get('inquiry_id') == inquiry['inquiry_id'] for d in state['deals'])):
            continue
        if code == old:
            fields.pop('bond_code_source', None)
            continue
        # 已有原文报价、并存多笔同名标的、或不同市场，均不能凭简称重新关联。
        if (inquiry.get('related_quote_ids') or any(i is not inquiry and
                _norm_bond_name_key(i['fields'].get('bond_name')) == name for i in _active_inquiries(state))):
            continue
        anchors = state['bond_anchors']
        old_key = _find_anchor_key(state, old, None, fields.get('market'))
        anchor = anchors.get(old_key)
        new_key = _bond_key(code, None)
        if (not anchor or anchor.get('bond_code_source') != 'master' or anchor.get('last_quote_id')
                or new_key in anchors or _norm_bond_name_key(anchor.get('bond_name')) != name):
            continue
        fields.update(bond_code=code, market=market)
        fields.pop('bond_code_source', None)
        fields.pop('security_id', None)
        del anchors[old_key]
        anchor.pop('bond_code_source', None)
        anchor.update(bond_key=new_key, bond_code=code, market=market,
                      aliases=_build_bond_aliases(fields.get('bond_name'), code, market))
        anchors[new_key] = anchor


def _spot_held_ids(state, message, text, subject=None):
    """否定动作仍要留下被点名的对象，但没有更新授权。"""
    focus = state.get('conversation_focus') or {}
    ref = _build_reference_context(state, message)
    ids = (_lot_reference_ids(message, ref) if ref['has_reference'] or message.get('target_quote_id')
           else set(focus.get('group_ids') or focus.get('ids') or ()))
    name = subject or re.split(r'不(?:要|用)?(?:动|改|变)|保持|别动|维持', text, maxsplit=1)[0].strip()
    for table,key in (('deals','deal_id'),('inquiries','inquiry_id'),('quotes','quote_id')):
        candidates = [q for q in state[table] if q.get(key) in ids and
                      (not name or _turn_matches_name(q, name))]
        if len(candidates) == 1:
            return [candidates[0][key]]
    return []


def _spot_part_origin(message, part, unit):
    """复用正文筛选时的原文映射。交给产品匹配与修订取证的坐标都属于外部消息。"""
    ranges = message.get('business_ranges')
    if not ranges:
        part['source_raw_text'] = message['raw_text']
        part['business_ranges'] = [(unit['start'],unit['end'])]
        return
    cursor = 0
    spans = []
    for a,b in ranges:
        left = max(0,unit['start']-cursor)
        right = min(b-a,unit['end']-cursor)
        if left < right:
            spans.append((a+left,a+right))
        cursor += b-a+1
    part['source_raw_text'] = message.get('source_raw_text') or ''
    part['business_ranges'] = spans


def _spot_program(state, message, units, product_resolver):
    """按原文位置执行。上一句的成功状态可以提供业务依据，独立句不共用数量或动作。"""
    staged = state
    records = []
    # 同一组点名指令先在组开始时核对目标。句界保持不变，冲突或例外失配时整组不落账。
    named = all(unit.get('subject_text') for unit in units)
    selected = [_spot_held_ids(state,message,u['text'],u['subject_text']) for u in units] if named else []
    denied = {key for u,ids in zip(units,selected) if u['action']=='hold' for key in ids}
    blocked = named and (not all(selected) or any(
        denied.intersection(ids) for u,ids in zip(units,selected) if u['action']!='hold'))
    assigned = set()
    for unit, ids in zip(units, selected):
        if unit['action']=='amend':
            if not unit.get('sequential') and assigned.intersection(ids):
                blocked = True
            assigned.update(ids)
    for seq, unit in enumerate(units, 1):
        part = conversation_part(message, unit, seq)
        _spot_part_origin(message,part,unit)
        unit = dict(unit)
        if blocked:
            unit['target_ids'] = selected[seq-1]
            result = dict(state=state, message_id=part['message_id'],processing_status='needs_clarification',
                          issues=[dict(code='AMBIGUOUS_BATCH_TARGET',message_id=part['message_id'])])
        elif unit['action'] == 'hold':
            unit['target_ids'] = _spot_held_ids(staged, part, part['raw_text'])
            result = _format_spot_output(
                staged, part, processing_status='ok', intents=['ACK'], quote_results=[],
                amendment_results=[], deal_results=[], message_items=[], shorthands=[], issues=[],
                attr_level='NONE', attr_reason='本句明确不改', target_inquiry_ids=[], target_quote_ids=[],
                gated_only=True,
            )
        elif (records and (unit.get('sequential') or re.match(r'^(?:剩下|余下|再退|这笔|该笔)',unit['text']))
              and (records[-1][2].get('processing_status') == 'needs_clarification'
                   or records[-1][0]['action']=='hold'
                   or records[-1][0]['action']=='take' and not records[-1][2].get('deal_results'))):
            result = dict(state=staged, message_id=part['message_id'], processing_status='needs_clarification',
                          issues=[{'code':'MISSING_ORDER_TARGET','message_id':part['message_id']}])
        else:
            result = process_spot_message(part, staged, hints={}, product_resolver=product_resolver,
                                          _single_clause=True,_units=[unit])
        records.append((unit, part, result))
        staged = result['state']
    if named and (blocked or any(r.get('processing_status')=='needs_clarification' or (
            u['action']=='amend' and not set(selected[n]).intersection(
                x['id'] for x in (r.get('message_analysis') or {}).get('context_delta',{}).get('objects',[])))
            for n,(u,_,r) in enumerate(records))):
        result = _format_spot_output(
            state, message, processing_status='needs_clarification', intents=['CHAT'], quote_results=[],
            amendment_results=[], deal_results=[], message_items=[], shorthands=[],
            issues=[dict(code='AMBIGUOUS_BATCH_TARGET',message_id=message['message_id'])],
            attr_level='UNRESOLVED',attr_reason='点名修改和保留项无法逐一核对，未提交这组变更',
            target_inquiry_ids=[],target_quote_ids=[],gated_only=True)
        records = [(dict(u,target_ids=selected[n],rejected=True),part,dict(result,message_id=part['message_id']))
                   for n,(u,part,_) in enumerate(records)]
    if (not named and len(units) >= 2 and all(u['action'] == 'amend' for u in units)
            and any(
                'DEAL_LOCKED' in ((r.get('message_analysis') or {}).get('gate_reasons') or [])
                or r.get('processing_status') == 'needs_clarification'
                or bool(r.get('issues'))
                for _, _, r in records
            )):
        all_issues = [iss for _, _, r in records for iss in (r.get('issues') or [])]
        all_gates = list(dict.fromkeys(
            g for _, _, r in records for g in ((r.get('message_analysis') or {}).get('gate_reasons') or [])
        )) or ['DEAL_LOCKED']
        rolled = _format_spot_output(
            state, message,
            processing_status='needs_clarification' if all_issues else 'ok',
            intents=['CHAT'], quote_results=[], amendment_results=[], deal_results=[],
            message_items=[], shorthands=[], issues=all_issues,
            attr_level='DEAL_LOCKED', attr_reason='多字段改成交含锁定或冲突项，整条原子拒绝未落账',
            target_inquiry_ids=[], target_quote_ids=[], gate_reasons=all_gates, gated_only=True,
        )
        records = [(dict(u, rejected=True), part, dict(rolled, message_id=part['message_id'])) for u, part, _ in records]
    return conversation_finish_units(message, state, records, 'spot')


def process_spot_message(
    message: dict,
    state_input: str | dict | None = None,
    *,
    hints: dict | None = None,
    segment_sink: list | None = None,
    product_resolver=None,
    _single_clause=False,
    _units=None,
) -> dict:
    """逐消息执行现券上下文解析与状态演进，返回包含最新 state 和结构化结果的完整字典。"""
    validate_spot_message(message)
    state = load_spot_state(state_input, message)
    message, ignored_reason = message_scope(message, 'spot', state=state)
    message = scope_reply(message, 'spot')
    units = [] if ignored_reason else (
        _units if _units is not None else conversation_plan(message, 'spot'))
    if (state.get('dialog_counterparty_institution') and not message.get('counterparty_institution')
            and message.get('conversation_type') != 'group'):
        message = dict(message, counterparty_institution=state['dialog_counterparty_institution'])
    identity_profile = extract_identity_profile(message, state)
    if message.get('identity_profile') is not None:
        state['_identity_profile'] = identity_profile
    effective_direction, _sender_party_role = _resolve_effective_message_direction(message, identity_profile)
    if message.get('message_direction') != effective_direction:
        message = {**message, 'message_direction': effective_direction}
    mid = str(message['message_id'])
    if hints is None and RULE_HINTS is not None:
        hints = RULE_HINTS.get()
    if segment_sink is None and SEGMENT_SINK is not None:
        segment_sink = SEGMENT_SINK.get()
    if isinstance(hints, dict) and str(hints.get('message_id') or '') != mid:
        hints = None
    rep = _ReportCtx(segment_sink, mid, message) if isinstance(segment_sink, list) else None
    raw_text = str(message.get('raw_text') or '')
    parser_text = raw_text
    if units and len(units)==1 and len(units[0].get('document_rows') or [])>1:
        # 使用前置层已确认的行界。只在解析副本等宽换行，不改引用、原文和字段坐标。
        base = units[0]['start'] if _single_clause else 0
        layout = list(raw_text)
        for row in units[0]['document_rows'][1:]:
            pos = row['start']-base-1
            if 0 <= pos < len(layout) and layout[pos] in ';；。':
                layout[pos] = '\n'
        parser_text = ''.join(layout)
    norm_raw_orig = norm_spot_text(parser_text).strip()
    norm_raw = norm_raw_orig if norm_raw_orig.lstrip().startswith('[withdraw msg]') else strip_placeholder_noise(norm_raw_orig).strip()

    if _party_conflict(state, message):
        # 调用方复用旧会话时禁止用新对手发旧单，保留原会话供正确参与人继续。
        empty = initial_spot_state(message)
        empty['version'] = state['version']
        result = _format_spot_output(
            empty, message, processing_status='needs_clarification', intents=[],
            quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
            issues=[{'message_id': mid, 'code': 'DIALOG_PARTY_MISMATCH',
                     'reason': '参与人与已有会话不一致，请使用对应会话。'}],
            attr_level='UNRESOLVED', attr_reason='会话参与人不一致',
            target_inquiry_ids=[], target_quote_ids=[], gate_reasons=['NO_TARGET'], gated_only=True,
        )
        result['state'] = state
        return result

    # 在展开嵌套引用前固定入口事实，首次写入和重投必须校验同一份输入。
    original_signature = conversation_fingerprint(message)
    # 幂等去重：已处理过的 message_id 不重复变更状态
    if mid in state.get('seen_message_ids', []) or mid in (state.get('message_quote_links') or {}):
        stored_signature = (state.get('sources', {}).get(mid) or {}).get('input_fingerprint')
        mismatch = bool(stored_signature and stored_signature != original_signature)
        if rep is not None:
            rep.finish_message()
        return _format_spot_output(
            state,
            message,
            processing_status='needs_clarification' if mismatch else 'ok',
            intents=['DUPLICATE_IGNORED'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[{'message_id':mid,'code':'MESSAGE_ID_CONFLICT'}] if mismatch else [],
            attr_level='NONE',
            attr_reason='重复消息幂等跳过',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 引用：被引消息不在会话里且涉及的券全未知时，先把引文快照重放为前序消息；再归纳引用上下文
    if ignored_reason:
        if rep is not None:
            rep.finish_message()
        body = withdrawn_receipt_body(message) if ignored_reason == 'WITHDRAWN_COPY' else ''
        count = 0
        if body:
            copies, _ = parse_deal_tickets(body, message_direction=message.get('message_direction'),
                                             identity_profile=identity_profile, **_ticket_institutions(message))
            count = len(copies)
        return _ignore_spot_turn(state, message, ignored_reason, withdrawn_count=count)
    # 在重放报价快照和进入任何成交分支前核对强引用。冲突不能降级为最近一笔。
    if message.get('conversation_type') != 'group' and any(message.get(k) for k in (
            'reply_reference','reply_context','reply_snapshot','reply_to_message_id','target_quote_id')):
        check = _build_reference_context(state, message)
        error = _spot_reference_failure(state, message, check, norm_raw)
        if not error and check.get('selected_target'):
            message = dict(message,target_quote_id=check['selected_target'])
        if error:
            if rep is not None:
                rep.finish_message()
            state['turn_seq'] += 1
            state['version'] += 1
            state['seen_message_ids'].append(mid)
            state['sources'][mid] = dict(message_id=mid,raw_text='',invalid_terms=True,
                input_fingerprint=original_signature,message_time=message.get('message_time'))
            _compact_spot_state(state, current_mid=mid, for_wire=False)
            return _format_spot_output(state, message, processing_status='needs_clarification', intents=['CHAT'],
                quote_results=[], amendment_results=[], deal_results=[], message_items=[], shorthands=[],
                issues=[dict(message_id=mid,code=error,reply_to_message_id=check.get('ref_message_id'))],
                attr_level='UNRESOLVED',attr_reason='引用信息冲突，未变更单据',target_inquiry_ids=[],
                target_quote_ids=[],gate_reasons=['NO_TARGET'],gated_only=True,reference_info={
                    'reply_to_message_id':check.get('ref_message_id'),'text_source':check.get('text_source'),
                    'linked_ids':check.get('linked_ids',[])[:12],'diverged':check['diverged']})
    if len(units) > 1:
        state.pop('_retreat_offer', None)
        return _spot_program(state, message, units, product_resolver)
    if units and units[0].get('restricted'):
        return _ignore_spot_turn(state,message,'NON_EXECUTABLE_DOCUMENT')
    # 规则直调和历史重放也必须经过与工作流 pre 相同的短称续报判定。
    if '_retreat_offer' not in state and '退' in raw_text and re.search(r'(?:再|继续)\s*出', raw_text):
        handler = globals().get('prepare_reference')
        if handler is None:
            from huaxia.spot_reference import prepare_reference as handler
        state, _ = handler(message, state)
    state = _maybe_replay_reply_snapshot(state, message)
    reference = _build_reference_context(state, message)
    pending_product_question = state.pop('pending_deal_product_question', None)
    if product_resolver is not None:
        message = dict(message, _product_resolver=product_resolver)

    state['turn_seq'] = int(state.get('turn_seq', 0)) + 1
    _expire_stale_inquiries(state, message)
    if (message.get('conversation_type') != 'group' and message.get('message_direction') == 'received'
            and not reference.get('has_reference')
            and not message.get('target_quote_id') and not ACK_CTX_NEGATION_RE.search(norm_raw)
            and not CONDITIONAL_RE.search(norm_raw)):
        _resolve_inferred_market_codes(
            state,
            norm_raw,
            full_raw=norm_spot_text(message.get('source_raw_text') or raw_text).strip() if _single_clause else norm_raw,
        )
    state['seen_message_ids'].append(mid)
    state.setdefault('sources', {})[mid] = {
        'message_id': mid,
        'input_fingerprint': original_signature,
        'sender_id': message.get('sender_id'),
        'message_direction': message.get('message_direction'),
        'message_time': message.get('message_time'),
        'raw_text': raw_text,
    }
    if units and units[0].get('members'):
        state['sources'][mid]['statement_ranges'] = [(x['start'],x['end'],x['action']) for x in units[0]['members']]
    if units and units[0].get('document_rows'):
        base = units[0]['start'] if _single_clause else 0
        state['sources'][mid]['document_ranges'] = [
            (x['start']-base,x['end']-base) for x in units[0]['document_rows']]
    if reference['has_reference'] or message.get('target_quote_id'):
        state['sources'][mid]['has_reference'] = True
    prior_deal_snaps = {
        str(d.get('deal_id')): copy.deepcopy(d)
        for d in (state.get('deals') or [])
        if d.get('deal_id')
    }
    state['_deal_amend_allow'] = []

    intents: list[str] = []
    quote_results: list[dict] = []
    fuzzy_results: list[dict] = []
    amendment_results: list[dict] = []
    deal_results: list[dict] = []
    message_items: list[dict] = []
    shorthands: list[dict] = []
    issues: list[dict] = []
    attribution_records: list[tuple[str, str]] = []
    target_inquiry_ids: list[str] = []
    target_quote_ids: list[str] = []
    target_fuzzy_inquiry_ids: list[str] = []
    gate_reasons: list[str] = []
    notices: list[dict] = []
    if reference.get('diverged'):
        issues.append({
            'message_id': mid,
            'code': 'REPLY_SNAPSHOT_DIVERGED',
            'reply_to_message_id': reference.get('ref_message_id'),
        })

    # 1. 撤回消息处理（如 G101 "[withdraw msg]【国利】..."，或撤回先前发出的行情/询价消息）
    if norm_raw.lstrip().startswith('[withdraw msg]'):
        withdrawn_body = re.sub(r'^\s*\[withdraw msg\]\s*', '', norm_raw, flags=re.I).strip()
        w_deals, _ = parse_deal_tickets(
            withdrawn_body,
            message_direction=message.get('message_direction'),
            identity_profile=identity_profile,
            **_ticket_institutions(message),
        )
        w_cancelled_quotes: list[dict] = []
        w_cancelled_items: list[dict] = []
        # S8：撤回行单列。撤回既有成交时，该成交状态变更仍留在 deal_results（下游要据此撤销）；
        # 撤回一张从未生成成交的成交单时，只生成撤回记录（wd- 序列，不占用 bd- 成交编号，不进 deal_results）。
        # 两类都列入 withdrawn_results，统计成交笔数时不计。
        w_withdrawn: list[dict] = []
        withdrawn_id = message.get('withdrawn_message_id') or reference.get('ref_message_id')
        linked_deals = _reply_deals(state, {**message, 'reply_to_message_id': withdrawn_id}) if withdrawn_id else []
        # 关联过成交的应答、复诵、修改行并非成交单本身。撤回时只接受该单的原始证据。
        source_deals = [d for d in linked_deals if _deal_chain(d)
                        and str(_deal_chain(d)[-1].get('message_id')) == str(withdrawn_id)]
        if w_deals:
            for wd in w_deals:
                pool = source_deals if withdrawn_id else _live_deals(state)
                matches = [d for d in pool if d.get('status') in ('confirmed', 'matched')
                           and _ticket_terms_match(state, d, wd, message)]
                if len(matches) == 1:
                    d = matches[0]
                    _withdraw_deal(state, d, mid, target_inquiry_ids)
                    deal_results.append(copy.deepcopy(d))
                    w_withdrawn.append(copy.deepcopy(d))
                else:
                    if matches or withdrawn_id:
                        issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
                    w_did = _alloc_id(state, 'withdrawn_deal', 'wd')
                    wd_fields = {k: v for k, v in wd.items() if k != 'evidence_text'}
                    wd_fields['exercise_type'] = wd_fields.get('exercise_flag')
                    p_form_w, _pv_w, p_disp_w = format_deal_price_display(
                        wd_fields.get('yield_pct'),
                        net_price=wd_fields.get('net_price'),
                        full_price=wd_fields.get('full_price'),
                    )
                    wd_fields['price_form'] = p_form_w
                    wd_fields['price_display'] = p_disp_w
                    enrich_delivery_date_fields(wd_fields, message.get('message_time'))
                    w_entity = {
                        'deal_id': w_did,
                        'withdrawn_id': w_did,
                        'inquiry_id': None,
                        'quote_id': None,
                        'status': 'withdrawn',
                        'counts_as_deal': False,
                        'withdrawn_message_id': mid,
                        'source_message_id': mid,
                        'confirmation_stage': wd.get('confirmation_stage') or 'withdrawn_ticket',
                        'fields': wd_fields,
                        'evidence_text': wd.get('evidence_text') or '',
                    }
                    w_log = state.setdefault('withdrawn_tickets', [])
                    w_log.append(copy.deepcopy(w_entity))
                    del w_log[:-20]
                    w_withdrawn.append(copy.deepcopy(w_entity))
            w_cancelled_items.extend(w_withdrawn)
        elif linked_deals:
            original = (state.get('sources') or {}).get(str(withdrawn_id), {}).get('raw_text')
            if (len(source_deals) == 1
                    and (not withdrawn_body or _norm_compare_text(withdrawn_body) == _norm_compare_text(original))):
                d = source_deals[0]
                _withdraw_deal(state, d, mid, target_inquiry_ids)
                deal_results.append(copy.deepcopy(d))
                w_withdrawn.append(copy.deepcopy(d))
                w_cancelled_items.extend(w_withdrawn)
            else:
                issues.append({'message_id': mid, 'code': 'AMBIGUOUS_CANCEL_TARGET'})
        elif withdrawn_body:
            w_quotes, _ = parse_market_quotes(withdrawn_body)
            w_bkeys = {
                _field_anchor_key(state, wq) or _bond_key(wq.get('bond_code'), wq.get('bond_name'))
                for wq in w_quotes
                if wq.get('bond_code') or wq.get('bond_name')
            }
            w_exp_ancs, _ = _match_explicit_bonds_in_text(state, withdrawn_body)
            for wa in w_exp_ancs:
                if wa.get('bond_key') and wa['bond_key'] != 'UNKNOWN':
                    w_bkeys.add(wa['bond_key'])
            wb_code, _, wb_name, _ = _extract_new_bond_from_line(withdrawn_body)
            if wb_code or wb_name:
                wb_k = _find_anchor_key(state, wb_code, wb_name) or _bond_key(wb_code, wb_name)
                if wb_k != 'UNKNOWN':
                    w_bkeys.add(wb_k)
            matched_src_eids: set[str] = set()
            for s_mid, src in state.get('sources', {}).items():
                if s_mid == mid:
                    continue
                if norm_spot_text(src.get('raw_text', '')).strip() == withdrawn_body:
                    matched_src_eids.update(state.get('message_quote_links', {}).get(s_mid, []))
            withdrawal_ids = _lot_reference_ids(message, reference) or matched_src_eids
            for q in state.get('quotes', []):
                if withdrawal_ids and not _lot_is_referenced(q, withdrawal_ids):
                    continue
                if q.get('status') != 'active':
                    continue
                q_bk = _bond_key(q['fields'].get('bond_code'), q['fields'].get('bond_name'))
                ev_match = len(withdrawn_body) >= 6 and (
                    withdrawn_body in norm_spot_text(q.get('evidence_text', ''))
                    or norm_spot_text(q.get('evidence_text', '')) in withdrawn_body
                )
                if q['quote_id'] in matched_src_eids or (q_bk != 'UNKNOWN' and q_bk in w_bkeys) or ev_match:
                    q['status'] = 'cancelled'
                    q['version'] += 1
                    q['updated_message_id'] = mid
                    if state.get('focus_quote_id') == q['quote_id']:
                        state['focus_quote_id'] = None
                    w_cancelled_quotes.append(copy.deepcopy(q))
                    w_cancelled_items.append(copy.deepcopy(q))
                    target_quote_ids.append(q['quote_id'])
                    _link_message_entity(state, mid, q['quote_id'])
            for inq in _active_inquiries(state):
                if withdrawal_ids and (not _lot_is_referenced(inq, withdrawal_ids) or _is_focus_closed(state, inq)):
                    continue
                i_bk = _bond_key(inq['fields'].get('bond_code'), inq['fields'].get('bond_name'))
                if inq['inquiry_id'] in matched_src_eids or (
                    i_bk != 'UNKNOWN' and i_bk in w_bkeys and (not w_quotes or not w_cancelled_quotes or message.get('message_direction') == 'sent')
                ):
                    inq['status'] = 'cancelled'
                    inq['version'] += 1
                    inq['updated_message_id'] = mid
                    if state.get('focus_inquiry_id') == inq['inquiry_id']:
                        _set_focus(state, None)
                    w_cancelled_items.append(copy.deepcopy(inq))
                    target_inquiry_ids.append(inq['inquiry_id'])
                    _link_message_entity(state, mid, inq['inquiry_id'])
        if rep is not None:
            seg_w = rep.open_line(norm_raw)
            rep.gate('WITHDRAW', speech_act='CANCEL_INTENT')
            seg_w.add_consumed(0, min(len(norm_raw), 14), 'confirm', '[withdraw msg]')
            rep.finish_message()
        state['version'] += 1
        _seal_prior_deals(state, prior_deal_snaps, allow_withdraw=True)
        _refresh_deal_results(state, deal_results)
        _refresh_deal_results(state, w_withdrawn)
        _compact_spot_state(state, current_mid=mid, for_wire=False)
        has_w_match = bool(w_deals or w_cancelled_quotes or target_inquiry_ids)
        return _format_spot_output(
            state,
            message,
            processing_status='needs_clarification' if issues else 'ok',
            intents=['CANCEL'],
            quote_results=w_cancelled_quotes,
            amendment_results=[],
            deal_results=deal_results,
            withdrawn_results=w_withdrawn,
            message_items=w_cancelled_items,
            shorthands=[],
            issues=issues,
            attr_level='L1_EXPLICIT_BOND' if has_w_match else 'NONE',
            attr_reason='撤回先发消息（[withdraw msg]）',
            target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
            target_quote_ids=list(dict.fromkeys(target_quote_ids)),
            gate_reasons=['WITHDRAW'],
            gated_only=True,
        )

    # 2. 非现券语料过滤（资金质押回购指令、验券折扣清单）
    if is_non_spot_message(norm_raw):
        if rep is not None:
            rep.open_line(norm_raw)
            rep.close_line('IGNORED')
            rep.finish_message()
        state['version'] += 1
        _seal_prior_deals(state, prior_deal_snaps, allow_withdraw=False)
        return _format_spot_output(
            state,
            message,
            processing_status='ignored_non_spot',
            intents=['IGNORE_NON_SPOT'],
            quote_results=[],
            amendment_results=[],
            deal_results=[],
            message_items=[],
            shorthands=[],
            issues=[],
            attr_level='NONE',
            attr_reason='识别为资金质押回购/验券折扣语料，非现券买卖行情',
            target_inquiry_ids=[],
            target_quote_ids=[],
        )

    # 3. 提取正式成交明细与首次/二次成交确认单
    ticket_positions = []
    issue_start = len(issues)
    deals, after_deals_text = parse_deal_tickets(
        norm_raw,
        message_direction=message.get('message_direction'),
        identity_profile=identity_profile,
        ticket_positions=ticket_positions,
        ticket_issues=issues,
        **_ticket_institutions(message),
    )
    if deals and ticket_positions[0]:
        after_deals_text = _receipt_transcript(after_deals_text, deals[0], ticket_positions[0])
    supplement_rows = set()
    for index in range(1, len(ticket_positions)):
        between = after_deals_text[ticket_positions[index - 1]:ticket_positions[index]]
        if (re.search(r'(?:补|更正|修改|变更|修正)[^\n]{0,12}(?:要素|户名|产品|账户)', between)
                and not _AMEND_REFUSAL.search(between) and not CONDITIONAL_RE.search(between)):
            supplement_rows.add(index)
    before_ticket, after_deals_text = _ticket_product_prefixes(after_deals_text, ticket_positions)
    # 单据位置是 norm_raw 坐标，产品证据在原文上查找，须先映回原文。
    raw_ticket_positions = _map_ticket_offsets(raw_text, norm_raw, ticket_positions) if deals else []
    stale_offer = not deals and _stale_offer_reply(state, message, reference, norm_raw)
    if stale_offer:
        issues.append({'message_id': mid, 'code': 'REFERENCE_TARGET_CONFLICT'})
        gate_reasons.append('NO_TARGET')
        state['sources'][mid]['invalid_terms'] = True
        intents.append('CHAT')
        attribution_records.append(('UNRESOLVED', '所引消息的报价已更新，不能自动接受新价量'))
    routed_edit = not deals and not stale_offer and _route_spot_edit(
        state, message, reference, norm_raw, intents, deal_results, amendment_results, message_items,
        target_inquiry_ids, issues, gate_reasons, attribution_records,quote_results,target_quote_ids,
    )
    collective = stale_offer or routed_edit or (not deals and _collective_action(
        state, message, reference, norm_raw, intents=intents, deal_results=deal_results,
        amendment_results=amendment_results, current_items=message_items, target_ids=target_inquiry_ids,
        target_quote_ids=target_quote_ids, issues=issues, gates=gate_reasons, attribution=attribution_records,
        quote_results=quote_results,
    ))
    followup = _deal_term_followup(state, message, norm_raw) if not deals and state.get('deals') and not collective else None
    if collective:
        after_deals_text, hints = '', None
    elif followup:
        did, gate, detail = followup
        gate_reasons.append(gate)
        state['sources'][mid]['deal_terms_reference'] = did
        if gate=='DEAL_TERMS_REVIEW':
            issues.append({'message_id':mid,'code':'DEAL_TERMS_REVIEW','target_ref':did})
        attribution_records.append(('L5_TEMPORAL_FOCUS', f'成交 {did} {detail}'))
        intents.append('CHAT')
        after_deals_text, hints = '', None
    elif not deals and state.get('deals'):
        if '\n' in after_deals_text:
            lines = [line.strip() for line in after_deals_text.splitlines() if line.strip()]
            if len(lines) >= 2 and all(_PRODUCT_CHANGE_RE.search(line) and (
                    _PRODUCT_LABEL_RE.search(line)
                    or re.match(
                        r'^(?:请|麻烦|帮我|把|将)?'
                        r'(?:(?:本方|我方|我司|本司|对方|对手方?|交易对手方?|你方|贵方|买方|买入方|卖方|卖出方)?(?:产品(?:户|账户)?|账户|户名|户|机构)'
                        r'|(?:改|修改|更改|变更|调整|更正|换)?(?:成交)?(?:清算|交割|结算|量|数量|面额|面值|金额|净价|全价|价格|价|收益率|利率|方向|行权|到期|债券|券码|标的|简称|对手机构|交易机构))',
                        line,
                    )
            ) for line in lines):
                after_deals_text = re.sub(
                    r'\r?\n(?:[ \t]*\r?\n)*',
                    lambda m: ',' + ' ' * (len(m.group(0)) - 1),
                    after_deals_text,
                )
        dialogue = _deal_product_dialogue(state, message, norm_raw, reference, pending_product_question, issues)
        if dialogue is not None:
            after_deals_text = ''
            gate_reasons.append('DEAL_PRODUCT_DIALOGUE')
            if dialogue:
                target, updates = dialogue
                evidence = _deal_products(message, updates, target, issues)
                if updates and _apply_deal_amendment(
                    state, target, message, amendment_results, attribution_level='L2_REPLY_REFERENCE',
                    product_evidence=evidence, **updates,
                ):
                    deal_results.append(copy.deepcopy(target))
                    message_items.append(copy.deepcopy(target))
                    intents.append('DEAL_AMEND')
                    attribution_records.append(('L2_REPLY_REFERENCE', '按唯一成交和问户侧更新产品'))
            elif state.get('pending_deal_product_question'):
                attribution_records.append(('L2_REPLY_REFERENCE', '询问原成交产品，等待对应方答复'))
        elif _is_pure_ack(norm_raw) and len(state['seen_message_ids']) >= 2:
            # “你看下”等请对方考虑的话不算新的上文，回溯到被请考虑的修改。
            prev_mid = next((m for m in reversed(state['seen_message_ids'][:-1]) if not _is_consider_request(
                str((state['sources'].get(m) or {}).get('raw_text') or ''))), '')
            previous = state['sources'].get(prev_mid) or {}
            recent = [d for d in _live_deals(state) if (d.get('last_revision') or {}).get('source_message_id') == prev_mid
                      and _deal_on_message_day(state, d, message)]
            group_revision = set(previous.get('group_revision_ids') or ())
            recent_ids = {d['deal_id'] for d in recent}
            if (recent and (len(recent) == 1 or group_revision == recent_ids)
                    and previous.get('message_direction') != message.get('message_direction')
                    and (not (reference['has_reference'] or message.get('target_quote_id'))
                         or recent_ids <= {d['deal_id'] for d in _reply_deals(state, message)})):
                for amended in recent:
                    _confirm_deal_revision(state, amended, mid)
                after_deals_text = ''
                intents.append('ACK')
                gate_reasons.append('DEAL_REVISION_CONFIRMED')
    allocation_parties = set()
    after_deals_text, allocations = _receipt_details(after_deals_text, deals, allocation_parties)
    for key in ('pending_deal_amend_id', 'amendment_receipt_id'):
        previous = _deal_by_id(state, state.get(key))
        if previous and not _deal_on_message_day(state, previous, message):
            state.pop(key, None)
            if key == 'pending_deal_amend_id':
                state.pop('pending_deal_product_role', None)
    pending_before = state.get('pending_deal_amend_id')
    if not deals or reference['has_reference']:
        state.pop('amendment_receipt_id', None)
    blocked_row = None
    # 以解析出的完整转让单据计数，不按换行数拆单。汇总、补要素和改量指令继续走原路径。
    independent = {i for i, d in enumerate(deals) if d.get('confirmation_stage') == 'broker_ticket'
                   and d.get('seller_raw') and d.get('buyer_raw') and d.get('volume_wan') and not d.get('amend_only')}
    # 否定的改单行不会成为成交候选，但它已明确指向被引原单。另一张独立新单
    # 不应继承该引用。只认同一行内的否定、改口、原券码及转让标识，普通否定语无效。
    separate_reply = False
    if len(independent) == 1 and reference['has_reference'] and _AMEND_REFUSAL.search(after_deals_text):
        prior = (_reply_targets_deal(state, message) or {}).get('fields') or {}
        code = str(prior.get('bond_code') or '').split('.')[0]
        single = deals[next(iter(independent))]
        if code and single.get('bond_code') and not _deal_bond_same(prior, single):
            separate_reply = any(
                _AMEND_REFUSAL.search(row) and _TICKET_CORRECTION_RE.search(row)
                and _TICKET_TRANSFER.search(row) and _ticket_has_code(row)
                and re.search(r'(?<![0-9])' + re.escape(code) + r'(?![0-9])', row)
                for row in after_deals_text.splitlines()
            )
    # 先用原成交尚未被本轮写回的要素确定竞争关系。不同产品均可改，但同文中与原户相符的
    # 完整回单优先于另一张仅券向量价相同的单；交换两行的先后不能改变分配。
    owners = {}
    seen_legs = set()
    groups = []
    created = {}
    if len(independent) > 1:
        legs = {i: dict(deals[i]) for i in independent if not deals[i].get('direction_conflict')}
        for leg in legs.values():
            _map_ticket_parties(leg, identity_profile)
        groups = _ticket_groups_at_start(state, message, legs, supplement_rows=supplement_rows)
        referenced_deals = {d['deal_id'] for d in _reply_deals(state, message)}
        rankings = {}
        unchanged = {}
        for old in _live_deals(state):
            did, original = old['deal_id'], old['fields']
            if did not in referenced_deals and not _deal_on_message_day(state, old, message):
                continue
            scores = {}
            for i, leg in legs.items():
                if (_agreement_conflict(original, leg) or not _ticket_identity_matches(original, leg)
                        or not _amendment_name_matches(original, leg)
                        or _opposite_institution_conflict(original, leg, message)):
                    continue
                same_number = bool(leg.get('agreement_no') and leg['agreement_no'] == original.get('agreement_no'))
                same_size = _num_close(original.get('volume_wan'), leg.get('volume_wan'))
                if not same_size and did not in referenced_deals and did != pending_before:
                    continue
                product_match = not _ticket_product_conflict(original, leg)
                scores[i] = (same_number, same_size, product_match)
                if same_size and product_match:
                    literal = bool(leg.get('evidence_text') and old.get('evidence_text') == leg['evidence_text'])
                    same_account = any(original.get(k) and leg.get(k)
                                       for k in ('our_account_raw', 'counterparty_account_raw'))
                    if literal or same_account:
                        unchanged.setdefault(i, {})[did] = (same_number, literal)
            if scores:
                rankings[did] = scores
        # 同批同要素时优先核完产品户唯一一致的回单。原户也重复时，只用整行完全一致的
        # 证据作消歧，不能单凭项号认领另一笔；余下单据才可依据唯一目标改户。
        exact = {}
        for i, matches in unchanged.items():
            strongest = max(matches.values())
            ids = [did for did, score in matches.items() if score == strongest]
            if len(ids) == 1:
                exact[i] = ids[0]
        for did, scores in rankings.items():
            available = {i: score for i, score in scores.items() if i not in exact or exact[i] == did}
            best = max(available.values(), default=None)
            rows = {i for i, score in available.items() if score == best}
            if (len(rows) > 1 and not best[2] and len({
                    (_product_key(legs[i].get('our_account_raw')), _product_key(legs[i].get('counterparty_account_raw')))
                    for i in rows}) > 1):
                rows.clear()
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT',
                               'target_ref': did, 'source': 'deal_terms',
                               'reason': '多张完整单据对应不同产品，无法唯一确定改户目标，保留原单并逐笔核对新单'})
            owners[did] = rows
    grouped = {i: order for order, indexes, *_ in groups for i in indexes}
    for index, d in enumerate(deals):
        # 处理原文中位于本张单据之前的更正，此时“上一笔”不能指向尚未入账的新单。
        for line in before_ticket.get(index, ()):
            handled = _consume_strict_deal_amend_utterance(
                state, message, line, amendment_results=amendment_results, deal_results=deal_results,
                current_items=message_items, intents=intents, attribution_records=attribution_records,
                seg_rec=rep.open_line(line) if rep is not None else None, issues=issues, gate_reasons=gate_reasons,
            )
            if not handled and not (_AMEND_REFUSAL.search(line) or CONDITIONAL_RE.search(line)):
                issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED')
            if rep is not None:
                rep.close_line()
        if d.get('amend_only'):
            row = ticket_positions[index]
            if row == blocked_row:
                continue
            if not index or ticket_positions[index - 1] != row:
                end = index + 1
                while end < len(deals) and ticket_positions[end] == row:
                    end += 1
                if not _short_amendment_targets_unique(state, message, deals[index:end]):
                    blocked_row = row
                    issues.append({'message_id': mid, 'code': 'DEAL_AMEND_TARGET_CONFLICT'})
                    continue
        separate = (len(independent) > 1 or separate_reply) and index in independent
        reserved = set()
        if separate:
            if d.get('leg_no') is not None and d.get('evidence_text'):
                key = (d['leg_no'], d['evidence_text'])
                if key in seen_legs:
                    continue
                seen_legs.add(key)
            used = state.get('message_quote_links', {}).get(mid, ())
            reserved = {did for did, rows in owners.items() if index not in rows or did in used}
        previous_count = len(deal_results)
        _ingest_deal_ticket(
            state,
            d,
            message,
            deal_results,
            message_items,
            intents,
            target_inquiry_ids,
            attribution_records,
            amendment_results,
            issues,
            ticket_start=raw_ticket_positions[index],
            ticket_end=raw_ticket_positions[index + 1] if index + 1 < len(raw_ticket_positions) else None,
            separate_legs=separate, reserved=reserved,
            supplement=index in supplement_rows, group_order=grouped.get(index),
        )
        if index in grouped and len(deal_results) == previous_count + 1:
            created[index] = _deal_by_id(state, deal_results[-1].get('deal_id'))
        if rep is not None and len(deal_results) > previous_count:
            rep.deal_lines.append({
                'deal_id': deal_results[-1]['deal_id'],
                'evidence_text': deal_results[-1].get('evidence_text') or '',
            })
    _confirm_ticket_groups(state, message, groups, created, target_inquiry_ids)
    if allocations:
        _attach_receipt_allocations(state, message, allocations, allocation_parties, deals, deal_results, message_items,
                                    amendment_results, issues)
    for issue in issues[issue_start:]:
        issue.setdefault('message_id', mid)
        if issue.get('code') in ('DEAL_AMEND_CONFLICT', 'DEAL_AMEND_TARGET_CONFLICT'):
            gate_reasons.append('DEAL_AMEND_CONFLICT')
    state.pop('amendment_receipt_id', None)

    # 明示的成交分句先与独立盘口、后续另一项报价拆开。不能将成交价交给报价提取器。
    after_deals_text, blocked_trade = _trade_clause_gate(after_deals_text)
    if blocked_trade:
        gate_reasons.append(blocked_trade)
        if blocked_trade == 'INVALID_OFFER_TERMS':
            issues.append({'message_id': mid, 'code': blocked_trade})
    reported_deal, after_deals_text = _priced_deal_statement(after_deals_text, state)
    trade_offer = _AT_TRADE_OFFER.search(after_deals_text)
    if '成交' in after_deals_text and '\n' not in after_deals_text and not trade_offer:
        # 仅点名标的的市场成交参考不构成新盘口。含独立报价的复合句继续逐段处理。
        reference_prices = []
        rest = _mask_market_trades(after_deals_text, reference_prices)
        if reference_prices and not re.search(r'[/]|中债|中证|估值|买|卖|出|收|报|给|bid|ofr|offer|\d\.\d', rest, re.I):
            notices.append({'code': 'MARKET_TRADE_REFERENCE', 'yield_pct': reference_prices[0]})
            state['sources'][mid]['reference_price_only'] = True
            gate_reasons.append('MARKET_TRADE_REFERENCE')
            after_deals_text = ''

    if not deals and _quote_reference_conflict(state, message, reference, after_deals_text):
        reason = '消息中的券码、市场或期次与引用报价不符，未修改原询价'
        issues.append({'message_id': mid, 'code': 'BOND_REFERENCE_CONFLICT', 'reason': reason})
        gate_reasons.append('BOND_REFERENCE_CONFLICT')
        attribution_records.append(('UNRESOLVED', reason))
        after_deals_text, hints = '', None

    # 补齐在谈标的也必须在解析新报价前完成。冲突时不凭新券码另建空单。
    if not deals and after_deals_text and '\n' not in after_deals_text:
        completion = _complete_order_name(state, message, reference, after_deals_text.strip())
        if completion is not None:
            if completion:
                target_inquiry_ids.append(completion['inquiry_id'])
                message_items.append(copy.deepcopy(completion))
                intents.append('BOND_NAME_COMPLETED')
                attribution_records.append(('L1_EXPLICIT_BOND', '同券补名，原询价价量不变'))
            else:
                issues.append({'message_id': mid, 'code': 'BOND_REFERENCE_CONFLICT'})
                gate_reasons.append('DEAL_LOCKED' if _unique_amend_deal(state, message) else 'NO_TARGET')
                attribution_records.append(('UNRESOLVED', '无法核实为同一只在谈债券，未迁移交易要素'))
            after_deals_text, hints = '', None

    # 在匹配历史别名、恢复价格尾数之前处理整条券名，不能把纯标的登记为空行情。
    name_only = (_single_name_evidence(after_deals_text) if after_deals_text and not deals
                 and not reported_deal and message.get('message_direction') == 'received' else None)
    if name_only:
        completed, linked = _complete_counter_bond(state, message, reference, name_only)
        if completed:
            quote_results.append(copy.deepcopy(completed))
            target_quote_ids.append(completed['quote_id'])
            message_items.extend(copy.deepcopy([completed, *linked]))
            target_inquiry_ids.extend(i['inquiry_id'] for i in linked)
            intents.append('BOND_NAME_COMPLETED')
            attribution_records.append(('L1_EXPLICIT_BOND', '同一报价方补全上轮唯一券名，原报价价量不变'))
        elif any(_deal_bond_same(d['fields'], name_only) and _deal_on_message_day(state, d, message)
                 for d in _live_deals(state)):
            gate_reasons.append('DEAL_LOCKED')
            name_only = None
        after_deals_text = ''

    # 4. 提取结构化私域行情（单条或批量 2~33 条）
    if after_deals_text:
        after_deals_text = _split_multi_bond_lines(after_deals_text, state)
    q_seg_log: list[dict] | None = [] if rep is not None else None
    wrapped_quote = (_wrapped_counter_quote(after_deals_text)
                     if after_deals_text and not deals and message.get('message_direction') == 'received' else None)
    if wrapped_quote:
        market_quotes, remaining_utterance = [wrapped_quote], ''
        if q_seg_log is not None:
            q_seg_log.append({'line_no': 1, 'text': after_deals_text, 'span': (0, len(after_deals_text)),
                              'status': 'PARSED', 'quote_index': 0})
    else:
        market_quotes, remaining_utterance = (
            parse_market_quotes(after_deals_text, segment_log=q_seg_log) if after_deals_text else ([], '')
        )
    lot_bonds = set()
    if not market_quotes and not deals and not reference.get('has_reference') and not message.get('target_quote_id'):
        simple, lot_bonds = _short_quote_lots(remaining_utterance)
        if lot_bonds and message.get('message_direction') == 'received':
            # 多档简式报价先整体入行情簿，不能让首档刚写入的锚点把同券后续档变成询价。
            market_quotes = [q for _, q in simple]
            posted = {line for line, _ in simple}
            sides = {q['quote_side'] for q in market_quotes}
            remainder = []
            for ln in remaining_utterance.splitlines():
                if ln in posted:
                    continue
                # 仅重申本批同一方向的说明行没有独立标的、价量或定向动作。
                if (not re.search(r'\d', ln) and not _LOT_ACTION_RE.search(ln)
                        and not QUESTION_MARKER_RE.search(ln) and not _bond_mention_starts(ln, state)
                        and sides == {_detect_direction(ln, 'received', identity_profile=identity_profile)[1]}):
                    continue
                remainder.append(ln)
            remaining_utterance = '\n'.join(remainder)
    is_sent = message.get('message_direction') == 'sent'
    sent_bonds = []
    if is_sent and market_quotes:
        wrapped = _wrapped_sent_inquiry(market_quotes, after_deals_text, remaining_utterance)
        if wrapped:
            market_quotes, remaining_utterance = [], wrapped
            if q_seg_log is not None:
                q_seg_log.clear()
        # 本方转发只识别券信息。单边口语指令和独立的尾句仍按原来的询价规则处理。
        converted_lines = []
        for mq in market_quotes:
            if is_formatted_market_quote(mq, market_quotes, after_deals_text):
                sent_bonds.append(mq)
            else:
                converted_lines.append(_short_form_quote_to_utterance(mq))
        market_quotes = []
        if converted_lines:
            if q_seg_log is not None and not sent_bonds:
                q_seg_log.clear()
            remaining_utterance = '\n'.join(x for x in [remaining_utterance, *converted_lines] if x and x.strip())
    if rep is not None and q_seg_log:
        rep.quote_lines.extend(q_seg_log)
    batch_qids = []
    last_ingested_quote = None
    proposal_quotes = []
    quote_keys = [(_bond_key(q.get('bond_code'), q.get('bond_name')), q.get('market')) for q in market_quotes]
    # 多券盘口按每行核对引用和在谈目标。没有授权的行只入行情簿。
    market_sheet = (len({key for key in quote_keys if key[0] != 'UNKNOWN'}) > 1
                    and any(is_formatted_market_quote(q, market_quotes, after_deals_text) for q in market_quotes))
    directed_ids = _lot_reference_ids(message, reference) if market_sheet else set()
    for mq, quote_key in zip(market_quotes, quote_keys):
        proposal = mq.pop('_directed_proposal', '')
        directed = bool(directed_ids) and any(
            _lot_is_referenced(item, directed_ids)
            and _inquiry_matches_bond(item, mq.get('bond_code'), mq.get('bond_name'), mq.get('market'))
            for group in ('inquiries', 'quotes') for item in state[group]
        )
        multi_lot = quote_key[0] != 'UNKNOWN' and quote_keys.count(quote_key) > 1
        passive = market_sheet and not (proposal or directed)
        request = _market_reply_to(state, mq) if passive and not (multi_lot or directed_ids) else None
        q_ent = _ingest_market_quote(
            state,
            mq,
            message,
            quote_results,
            amendment_results,
            message_items,
            intents,
            target_inquiry_ids=target_inquiry_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            multi_lot=multi_lot,
            independent_market=passive and not request,
            market_reply_to=request,
        )
        last_ingested_quote = q_ent
        for side, leg in (q_ent['fields'].get('market_prices') or {}).items():
            if leg.get('risk'):
                issues.append(
                    {
                        'source': 'quote_price',
                        'code': leg['risk'],
                        'field': side + '_price',
                        'target_ref': q_ent['quote_id'],
                        'quote_id': q_ent['quote_id'],
                        'side': side,
                        'reason': _PRICE_RISK_TEXT[leg['risk']],
                    }
                )
        if proposal:
            proposal_quotes.append((proposal, q_ent))
        batch_qids.append(q_ent['quote_id'])
        target_quote_ids.append(q_ent['quote_id'])

    # F-C 的残余行和规则识别使用同样的收发边界。
    if isinstance(hints, dict) and hints.get('extra_quote_lines') and not name_only:
        residual_nos = {int(item['line_no']) for item in (q_seg_log or []) if item.get('status') == 'RESIDUAL' and item.get('line_no') is not None}
        allow_all_extra = not bool(q_seg_log)
        for eq_item in sorted(hints.get('extra_quote_lines') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(eq_item, dict):
                continue
            sp_id = str(eq_item.get('source_patch_id') or '')
            lno = eq_item.get('line_no')
            if not allow_all_extra and residual_nos and (lno not in residual_nos):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:LINE_NOT_RESIDUAL')
                continue
            code_c, mkt_c = split_code_market(str(eq_item.get('bond_code') or '')) if eq_item.get('bond_code') else (None, None)
            if is_sent:
                sent_bonds.append({'bond_code': code_c, 'market': mkt_c, 'bond_name': eq_item.get('bond_name')})
                if rep is not None:
                    rep.record_hint_result(sp_id, True, 'applied')
                continue
            q_extra = _default_quote_fields(
                bond_code=code_c,
                market=mkt_c,
                bond_name=eq_item.get('bond_name'),
                quote_side=eq_item.get('side') or ('bilateral' if (eq_item.get('bid_yield_pct') is not None and eq_item.get('ofr_yield_pct') is not None) else ('bid' if eq_item.get('bid_yield_pct') is not None else 'ofr')),
                bid_yield_pct=eq_item.get('bid_yield_pct'),
                ofr_yield_pct=eq_item.get('ofr_yield_pct'),
                bid_volume_wan=eq_item.get('bid_volume_wan'),
                ofr_volume_wan=eq_item.get('ofr_volume_wan'),
                yield_pct=eq_item.get('ofr_yield_pct') if eq_item.get('ofr_yield_pct') is not None else eq_item.get('bid_yield_pct'),
                volume_wan=eq_item.get('ofr_volume_wan') if eq_item.get('ofr_volume_wan') is not None else eq_item.get('bid_volume_wan'),
            )
            q_extra['evidence_text'] = str(eq_item.get('evidence') or '')
            if _detect_direction(q_extra['evidence_text'], 'received', identity_profile=identity_profile)[1] == q_extra['quote_side']:
                q_extra['side_source'] = 'explicit'
            q_ent_ex = _ingest_market_quote(
                state,
                q_extra,
                message,
                quote_results,
                amendment_results,
                message_items,
                intents,
                target_inquiry_ids=target_inquiry_ids,
                target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            )
            batch_qids.append(q_ent_ex['quote_id'])
            target_quote_ids.append(q_ent_ex['quote_id'])
            if rep is not None:
                rep.record_hint_result(sp_id, True, 'applied')

    bond_mentions = _remember_sent_bonds(state, message, sent_bonds) if sent_bonds else []
    if bond_mentions:
        attribution_records.append(('L1_EXPLICIT_BOND', '本方转发仅提取债券身份'))
    if len(batch_qids) >= 2:
        state['recent_batch_quote_ids'] = batch_qids
        cand_fids = [q.get('parent_fuzzy_inquiry_id') for q in quote_results if q.get('parent_fuzzy_inquiry_id')]
        if cand_fids:
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {cand_fids[0]} 的批量候选报价 ({len(batch_qids)}只)"))
        else:
            attribution_records.append(('NEW_ENTITY', f'批量格式化 {len(batch_qids)} 条现券私域行情'))
    elif len(batch_qids) == 1:
        pfid = last_ingested_quote.get('parent_fuzzy_inquiry_id') if last_ingested_quote else None
        b_label = f"{quote_results[0]['fields'].get('bond_code') or ''} {quote_results[0]['fields'].get('bond_name') or ''}".strip()
        if pfid:
            sfi_cat = next((fz['fields'].get('category') for fz in state.get('fuzzy_inquiries', []) if fz['fuzzy_inquiry_id'] == pfid), '')
            attribution_records.append(('L1_CANDIDATE_QUOTE', f"响应模糊询盘 {pfid}({sfi_cat}) 的候选报价 {b_label}"))
        else:
            attribution_records.append(('L1_EXPLICIT_BOND', f"格式化现券行情 {b_label}"))

    same_msg_quote = last_ingested_quote if len(batch_qids) == 1 else None
    # 多券行情里的独立定向提议归属它所在的券行。后续普通盘口刷新不能抢走提议。
    if (len(batch_qids) > 1 and len(proposal_quotes) == 1
            and message.get('message_direction') == 'received'
            and remaining_utterance.strip().rstrip('!。~').strip() == proposal_quotes[0][0]):
        same_msg_quote = proposal_quotes[0][1]
    same_msg_anchor = None
    if same_msg_quote is not None:
        ak = _field_anchor_key(state, same_msg_quote['fields'])
        same_msg_anchor = state['bond_anchors'].get(ak) if ak else None
    elif bond_mentions:
        same_msg_anchor = _sent_bond_anchor(state, message)

    if reported_deal:
        _record_priced_deal(state, message, reported_deal, reference, same_msg_quote, deal_results,
                            message_items, target_inquiry_ids, issues)
        notices.append({'code': 'STATED_DEAL_PRICE', 'terms': reported_deal})
        if 'DEAL_REPORT' not in intents:
            intents.insert(0, 'DEAL_REPORT')
        attribution_records.append(('L1_EXPLICIT_BOND' if reported_deal.get('bond_code') else 'UNRESOLVED',
                                    '独立明价成交，按明示收益率记录，缺少必要要素时待核'))

    # 5. 解析剩余口语询价/议价/非标数字/改价改量/户名交割补充
    if remaining_utterance:
        _process_utterance_text(
            state,
            remaining_utterance,
            message,
            quote_results=quote_results,
            amendment_results=amendment_results,
            deal_results=deal_results,
            fuzzy_results=fuzzy_results,
            current_items=message_items,
            shorthands=shorthands,
            intents=intents,
            issues=issues,
            attribution_records=attribution_records,
            target_inquiry_ids=target_inquiry_ids,
            target_quote_ids=target_quote_ids,
            target_fuzzy_inquiry_ids=target_fuzzy_inquiry_ids,
            same_message_quote=same_msg_quote,
            same_message_anchor=same_msg_anchor,
            lot_bonds=lot_bonds,
            reference=reference,
            gate_reasons=gate_reasons,
            notices=notices,
            report_ctx=rep,
            hints=hints,
            identity_profile=identity_profile,
        )

    # S2 / FR-06.1：格式化、口语和补充行全部入簿后再判断本轮是否只有一个定向报价。
    recap = not is_sent and _same_bond_quote_recap(quote_results, norm_raw)
    # 同一消息可以有回单和另一券的定向推券。只用后一段判定报价资格，不继承回单的量、清算及双方。
    separate = False
    if not is_sent and len(quote_results)==1:
        fragment = (quote_results[0].get('evidence_text') or '').strip()
        separate = bool(_INDEPENDENT_OFFER.search(fragment))
    if ((len(quote_results) == 1 or recap) and not (reported_deal or trade_offer or name_only)
            and (separate or not (deals or deal_results))
            and not is_sent and not issues and not gate_reasons):
        quote = quote_results[-1]
        qf = quote['fields']
        tail = remaining_utterance if market_quotes else ''
        eval_message = message
        if separate:
            eval_message = dict(message,raw_text=fragment)
            if re.fullmatch(r'[\s,，。]*(?:能接|能收|可收|能出|可以接|可以收|能拿|要|能要)(?:吗|么)?[？?！!。]*',tail.strip()):
                tail = ''
        if (quote.get('status') == 'active' and not quote.get('parent_fuzzy_inquiry_id')
                and _is_counter_directed_single_quote(state, eval_message, qf, tail, wrapped=bool(wrapped_quote or recap))):
            live = [i for i in _active_inquiries(state) if not _is_focus_closed(state, i)
                    and _inquiry_matches_bond(i, qf.get('bond_code'), qf.get('bond_name'), qf.get('market'))
                    and not _opposite_counter_proposal(i, qf)]
            updated = any(quote['quote_id'] in i.get('related_quote_ids',()) for i in state['inquiries']
                          if i['inquiry_id'] in target_inquiry_ids)
            if (not updated and (separate or not (live or target_inquiry_ids))
                    and not (reference.get('has_reference') or message.get('target_quote_id'))):
                _open_counter_directed_inquiry(
                    state, quote, same_msg_anchor, message, message_items, intents,
                    target_inquiry_ids, attribution_records,
                )
            if any(i['inquiry_id'] in target_inquiry_ids and quote['quote_id'] in i.get('related_quote_ids', ())
                   for i in state['inquiries']):
                quote['directed'] = True

    if trade_offer and not reported_deal and (quote_results or target_inquiry_ids) and not issues:
        notices.append({'code': 'TRADE_PRICE_OFFER'})

    # F-A/F-B 双确认后的高风险新建询价（hints.new_inquiries）
    if (isinstance(hints, dict) and hints.get('new_inquiries') and not reported_deal and not sent_bonds and not name_only
            and 'UNASSIGNED_ACCOUNT' not in gate_reasons):
        is_sent_msg = (message.get('message_direction') or 'received') != 'received'
        for ni_item in sorted(hints.get('new_inquiries') or [], key=lambda x: str((x or {}).get('source_patch_id') or '')):
            if not isinstance(ni_item, dict):
                continue
            sp_id = str(ni_item.get('source_patch_id') or '')
            ni_fields = dict(ni_item.get('fields') or {})
            if not is_sent_msg and any(ni_fields.get(k) is not None for k in ('yield_pct', 'volume_wan', 'our_account_raw', 'settlement_raw')):
                if rep is not None:
                    rep.record_hint_result(sp_id, False, 'ignored:WRONG_SIDE')
                continue
            ni_code, ni_mkt = split_code_market(str(ni_fields.get('bond_code') or '')) if ni_fields.get('bond_code') else (None, None)
            ni_name = ni_fields.get('bond_name')
            existing_ni = next((i for i in reversed(_active_inquiries(state)) if _inquiry_matches_bond(i, ni_code, ni_name)), None)
            if existing_ni is not None:
                ef = existing_ni['fields']
                applied_any = False
                for fk in ('our_direction', 'yield_pct', 'volume_wan', 'counter_yield_pct', 'counter_volume_wan', 'exercise_flag', 'settlement_raw', 'our_account_raw'):
                    if ni_fields.get(fk) is not None and ef.get(fk) is None:
                        ef[fk] = ni_fields[fk]
                        applied_any = True
                if applied_any:
                    _enrich_inquiry_bid_ofr_highlight(existing_ni)
                    existing_ni['version'] += 1
                    existing_ni['updated_message_id'] = mid
                    existing_ni['updated_turn_seq'] = state.get('turn_seq', 0)
                    current_items_ni = copy.deepcopy(existing_ni)
                    message_items.append(current_items_ni)
                    _set_focus(state, existing_ni['inquiry_id'])
                    target_inquiry_ids.append(existing_ni['inquiry_id'])
                    if rep is not None:
                        rep.record_hint_result(sp_id, True, 'applied')
                else:
                    if rep is not None:
                        rep.record_hint_result(sp_id, False, 'ignored:SLOT_ALREADY_SET')
            else:
                inq_id_ni = _alloc_id(state, 'inquiry', 'si')
                ni_dir = ni_fields.get('our_direction') if ni_fields.get('our_direction') in ('bid', 'ofr') else None
                inq_ni = {
                    'inquiry_id': inq_id_ni,
                    'business_quote_id': 'sqi-' + inq_id_ni.split('-', 1)[1],
                    'related_quote_ids': [],
                    'version': 1,
                    'status': 'inquiring' if is_sent_msg else 'negotiating',
                    'created_by_our': is_sent_msg,
                    'our_participated': is_sent_msg,
                    'business_date': _business_date(message) if _business_date(message) != '1970-01-01' else state.get('business_date', '1970-01-01'),
                    'created_message_id': mid,
                    'updated_message_id': mid,
                    'updated_turn_seq': state.get('turn_seq', 0),
                    'updated_epoch_hours': _message_epoch_hours(message.get('message_time')),
                    'source_message_ids': [mid],
                    'counterparty_sender_id': message.get('sender_id') if not is_sent_msg else None,
                    'last_proposer': 'our' if is_sent_msg else 'counter',
                    'fields': {
                        'bond_code': ni_code,
                        'market': ni_mkt,
                        'bond_name': ni_name,
                        'tenor_raw': None,
                        'our_direction': ni_dir,
                        'yield_pct': ni_fields.get('yield_pct') if is_sent_msg else None,
                        'counter_yield_pct': ni_fields.get('counter_yield_pct'),
                        'volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'counter_volume_wan': ni_fields.get('counter_volume_wan'),
                        'filled_volume_wan': 0.0,
                        'remaining_volume_wan': ni_fields.get('volume_wan') if is_sent_msg else None,
                        'net_price': None,
                        'full_price': None,
                        'our_price_form': '收益率',
                        'counter_price_form': '收益率',
                        'exercise_flag': ni_fields.get('exercise_flag'),
                        'settlement_raw': ni_fields.get('settlement_raw') if is_sent_msg else None,
                        'our_account_raw': ni_fields.get('our_account_raw') if is_sent_msg else None,
                        'account_allocations': [],
                        'counterparty_institution_raw': message.get('counterparty_name'),
                        'counterparty_institution_from_session': bool(message.get('counterparty_name')),
                        'broker_raw': None,
                        'price_notation': 'ABSOLUTE',
                        'raw_price_token': None,
                        'anchor_yield_pct': ni_fields.get('yield_pct') or ni_fields.get('counter_yield_pct'),
                    },
                }
                enrich_delivery_date_fields(inq_ni['fields'], message.get('message_time'))
                _enrich_inquiry_bid_ofr_highlight(inq_ni)
                state['inquiries'].append(inq_ni)
                message_items.append(copy.deepcopy(inq_ni))
                _set_focus(state, inq_id_ni)
                target_inquiry_ids.append(inq_id_ni)
                _link_message_entity(state, mid, inq_id_ni)
                if ni_code or ni_name:
                    _upsert_bond_anchor(state, bond_code=ni_code, market=ni_mkt, bond_name=ni_name, inquiry_id=inq_id_ni, message_id=mid)
                if 'NEW_INQUIRY' not in intents:
                    intents.append('NEW_INQUIRY')
                if rep is not None:
                    rep.record_hint_result(sp_id, True, 'applied')

    if rep is not None:
        rep.finish_message()

    if name_only and not quote_results:
        bond_mentions = [{k: name_only[k] for k in ('bond_code', 'market', 'bond_name')}]
        if (not name_only['corrected'] and message.get('conversation_type') != 'group'
                and not reference.get('has_reference') and not message.get('target_quote_id')):
            state['sources'][mid].update(designated_bond=bond_mentions[0], dialog_signature=_dialog_signature(message))
    if bond_mentions and set(intents) <= {'ACK', 'CHAT'} and not target_inquiry_ids and not deal_results:
        intents = ['BOND_INFO']
        state['sources'][mid]['bond_info_only'] = True
    elif not intents:
        intents.append('NEW_QUOTE' if market_quotes and quote_results and not target_inquiry_ids and not deal_results else 'CHAT')
    source = state['sources'][mid]
    receipt_ids = source.get('receipt_ids') or {}
    if len(deal_results) + len(receipt_ids) == 1 and not (quote_results or amendment_results or issues):
        # 仅核对的同号回单不在新增成交结果中，也能为下一句重复量提供唯一依据。
        single = deal_results[0] if deal_results else _deal_by_id(state, next(iter(receipt_ids)))
        if (single and single.get('status') in ('matched', 'confirmed')
                and set(intents) <= ({'ACK'} if receipt_ids else {'MATCH_CONFIRM', 'DEAL_REPORT'})
                and not set(target_inquiry_ids).difference({single.get('inquiry_id')})):
            source['single_trade_id'] = single['deal_id']
            source['dialog_signature'] = _dialog_signature(message)
    # 实际新报价、补充及换券会建立自己的上下文。否定、单要素认可或等待不授权下一句裸成交。
    if source.pop('check_take_interruption', False) and set(intents) <= {'CHAT', 'ACK', 'CANCEL'}:
        source['priced_take_blocked'] = True
        gate_reasons.append('HOLD_CHAT')
        if not (quote_results or amendment_results or deal_results or 'CANCEL' in intents):
            target_inquiry_ids.clear()
    # 中间的补量衔接语可能只带焦点询价 ID，尚未写入消息与询价的业务关联。
    if (is_sent and target_inquiry_ids) or (not is_sent and intents in (['ACK'], ['CHAT'])):
        source['dialog_signature'] = _dialog_signature(message)
    if (intents in (['ACK'], ['CHAT']) and not (
            is_sent or issues or target_inquiry_ids or target_quote_ids or deals or source.get('has_reference'))):
        if (intents == ['ACK'] and not ACK_CTX_NEGATION_RE.search(norm_raw)
                and not QUESTION_MARKER_RE.search(norm_raw) and not CONDITIONAL_RE.search(norm_raw)):
            source['unlinked_ack'] = True
        elif state.get('focus_bond_info') and _short_neutral_reply(state, source):
            source['unlinked_comment'] = True
    if pending_before and 'DEAL_AMEND' not in intents and not _is_pure_ack(norm_raw) and not _is_consider_request(norm_raw):
        state.pop('pending_deal_amend_id', None)
    if not state.get('pending_deal_amend_id'):
        state.pop('pending_deal_product_role', None)

    # 会话身份可以先于第一张行情到达，后续无机构列的消息仍受原双方约束。
    if state['inquiries'] or state['quotes'] or state['deals'] or _dialog_institution(message):
        state.setdefault('dialog_parties', {}).update(_dialog_parties(message))
        if _dialog_institution(message):
            state['dialog_counterparty_institution'] = message['counterparty_institution']
    state['version'] += 1
    # 明确改动单笔总量时，旧分摊只保留在修改历史中。新分配未确认前不按旧比例自动分摊。
    for change in amendment_results:
        if change.get('target_type') != 'deal':
            continue
        old, new = change['before_fields'], change['after_fields']
        if (old.get('volume_wan') != new.get('volume_wan') and any(
                len(old.get(key) or ()) > 1 and not new.get(key)
                for key in ('account_allocations', 'counterparty_account_allocations'))):
            issues.append({'message_id': mid, 'code': 'DEAL_ALLOCATION_REQUIRED',
                           'target_ref': change['deal_id'], 'reason': '成交总量已改，请重新确认产品分配'})
    if issues:
        state.setdefault('issues', []).extend(issues)
    _seal_prior_deals(state, prior_deal_snaps, allow_withdraw='CANCEL' in intents)
    _refresh_deal_results(state, deal_results)
    if deal_results:
        _refresh_deal_results(state, message_items)
    supp_ids = list(dict.fromkeys(str(x) for x in (state.pop('_deal_supplements_turn', []) or [])))
    deal_by_id_now = {str(d.get('deal_id')): d for d in (state.get('deals') or []) if d.get('deal_id')}
    deal_supplements = [copy.deepcopy(deal_by_id_now[x]) for x in supp_ids if x in deal_by_id_now]
    _compact_spot_state(state, current_mid=mid, for_wire=False)

    primary_attr_level = attribution_records[0][0] if attribution_records else 'NONE'
    primary_attr_reason = '；'.join(dict.fromkeys(r for _, r in attribution_records if r)) or '无状态变更'
    status = 'needs_clarification' if issues else 'ok'
    if 'DEAL_LOCKED' in gate_reasons:
        notices.append({'message_id': mid, 'code': 'DEAL_LOCKED'})
    # R9: 含 CANCEL 撤单或只被门闩拦下、无其他业务变更的消息均置 gated_only，禁止模型补槽
    gated_only = (
        ('CANCEL' in intents and set(intents) <= {'CANCEL', 'CHAT', 'ACK'})
        or (
            bool(gate_reasons)
            and set(intents) <= {'CHAT', 'ACK'}
            and not (quote_results or amendment_results or deal_results or fuzzy_results)
        )
    )
    reference_info = None
    if reference.get('has_reference'):
        reference_info = {
            'reply_to_message_id': reference.get('ref_message_id'),
            'text_source': reference.get('text_source'),
            'linked_ids': list(reference.get('linked_ids') or [])[:12],
            'diverged': bool(reference.get('diverged')),
        }

    result = _format_spot_output(
        state,
        message,
        processing_status=status,
        intents=intents,
        quote_results=quote_results,
        fuzzy_results=fuzzy_results,
        amendment_results=amendment_results,
        deal_results=deal_results,
        message_items=message_items,
        shorthands=shorthands,
        issues=issues,
        attr_level=primary_attr_level,
        attr_reason=primary_attr_reason,
        target_inquiry_ids=list(dict.fromkeys(target_inquiry_ids)),
        target_quote_ids=list(dict.fromkeys(target_quote_ids)),
        target_fuzzy_inquiry_ids=list(dict.fromkeys(target_fuzzy_inquiry_ids)),
        gate_reasons=list(dict.fromkeys(gate_reasons)),
        gated_only=gated_only,
        notices=notices,
        reference_info=reference_info,
        deal_supplements=deal_supplements,
        bond_mentions=bond_mentions,
        formal_ticket_in_message=bool(deals),
    )
    if (not is_sent and 'STAND_FIRM_NO_NUMBER' in gate_reasons and len(set(target_inquiry_ids))==1
            and not (issues or quote_results or deal_results or amendment_results)):
        # 对手坚持原盘口时只展示仍有效的原档。单独报量缺价不能冲掉双边行情。
        order = _inquiry_by_id(state,target_inquiry_ids[0])
        if order and not _is_focus_closed(state,order) and _inquiry_on_message_day(state,order,message):
            f = order['fields']
            qid = f.get('counter_market_quote_id')
            origin = next((q for q in state['quotes'] if q.get('quote_id')==qid),None)
            if (origin and origin.get('status')=='active' and origin.get('message_direction')=='received'
                    and qid in order.get('related_quote_ids',()) and qid not in _closed_quote_ids(state)
                    and origin.get('sender_id')==message.get('sender_id')
                    and origin.get('updated_message_id')==f.get('counter_market_source_message_id')
                    and f.get('counter_yield_pct') is None and not order.get('firm_counter_yield_pct')
                    and origin['fields'].get('quote_side')=='bilateral'):
                result['quote_results'] = [dict(status='reference',reference_only=True,message_direction='received',
                    source_message_id=origin['updated_message_id'],source_quote_id=qid,quote_id=None,
                    source_quote_version=origin.get('version'),fields=copy.deepcopy(origin['fields']))]
                result['message_analysis'].update(reference_quote_count=1,observation_only=True,
                                                 attribution_reason='对方坚持原盘口，展示本券原档，未改动协商条件')
    if sent_bonds and intents == ['BOND_INFO'] and not (issues or quote_results or deal_results or target_inquiry_ids):
        # 转发的双边盘口是本轮行情资料。只保留本条的真实两侧，不分配业务报价号或授权承价。
        references = [
            dict(status='reference',reference_only=True,message_direction='sent',
                 source_message_id=mid,quote_id=None,evidence_text=row.get('evidence_text'),
                 fields={key:value for key,value in row.items() if key!='evidence_text'})
            for row in sent_bonds if row.get('quote_side')=='bilateral' and row.get('side_source')=='structure'
            and all(row.get(side+'_yield_pct') is not None or row.get(side+'_price_yuan') is not None
                    or (row.get('market_prices') or {}).get(side) for side in ('bid','ofr'))
        ]
        if references:
            # 单独转发时只留资料。能唯一定位同日已参与的询价时，另外提供该询价的盘口对照。
            snapshots=[]
            for book in references:
                f=book['fields']
                related=[o for o in _active_inquiries(state) if not _is_focus_closed(state,o)
                         and (o.get('our_participated') or o.get('created_by_our'))
                         and _inquiry_on_message_day(state,o,message)
                         and _inquiry_matches_bond(o,f.get('bond_code'),f.get('bond_name'),f.get('market'))]
                if len(related)==1:
                    book['reference_inquiry_id']=related[0]['inquiry_id']
                    result['quote_results'].append(book)
                else:
                    snapshots.append({k:v for k,v in f.items() if v is not None and k in (
                        'bond_code','bond_name','market','bid_yield_pct','ofr_yield_pct','bid_price_yuan',
                        'ofr_price_yuan','market_prices','bid_volume_wan','ofr_volume_wan','quote_side')})
            result['message_analysis'].update(reference_quote_count=len(references),
                reference_quotes=snapshots,observation_only=True,attribution_reason='本方转发的市场盘口，只供参考')
            state['conversation_focus'] = dict(stage='reference',ids=[],group_ids=[],
                                                business_date=state['business_date'],message_id=mid)
    return conversation_commit(state, message, result, 'spot', before=state_input)
