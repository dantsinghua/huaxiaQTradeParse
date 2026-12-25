"""资金应答确认裁决、提案接受与修订终结（am_ack_resolution / am_finalize）。"""

import copy
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.money_amendments.targets import (
        AM_ACCOUNT_DIRECT_FIELDS, AM_DIRECT_FIELDS, AM_FIELDS, _AM_ACK_LEAD, _am_engine,
        _am_full_restatement, _am_guard, am_complete_numeric_change, am_explicit_account_op,
        am_explicit_reference, am_reference, am_sync,
    )
    from huaxia.money_amendments.operations import am_apply_candidate, am_direct_apply

def _am_strip_ack_and_target_prefix(raw, state, engine):
    """剥离前导应答词和目标指代（指示代词、序数、期限、已知户名），返回 (剩余文本, 命中的活跃询价集合)。"""
    text = _am_guard('cg_strip_broker')(raw).strip()
    active = [i for i in (state.get('inquiries') or []) if i.get('status') not in ('cancelled', 'withdrawn')]
    named_sets = []
    changed = True
    while text and changed:
        changed = False
        lead = _AM_ACK_LEAD.match(text)
        if lead and 0 < lead.end() < len(text):
            text = text[lead.end():].lstrip(' ，,、:：')
            changed = True
            continue
        dem = re.match(r'^(?:上面|刚才)?[这本该那]\s*(?:[一1]\s*)?[笔单][，,、:：\s]*', text)
        if dem and dem.end() < len(text):
            text = text[dem.end():].lstrip()
            changed = True
            continue
        ord_m = re.match(
            r'^(?:第\s*([1-9]\d{0,2}|[一二两三四五六七八九十]{1,3})\s*[笔档条]|前者|后者|前一[笔档]|后一[笔档]|最后一[笔档])\s*[，,、:：\s]*',
            text,
        )
        if ord_m and ord_m.end() < len(text):
            num = _am_guard('cg_ordinal')(ord_m[1] or ord_m[0].strip(), len(active))
            if 1 <= num <= len(active):
                named_sets.append({active[num - 1]['inquiry_id']})
            text = text[ord_m.end():].lstrip()
            changed = True
            continue
        ten_m = re.match(r'^(隔夜|O/N|(?<![A-Za-z])ON(?![A-Za-z])|[1-9]\d*\s*(?:个月|[dDmM天日月]))(?:那笔|这笔)?\s*[，,、:：\s]*', text, re.I)
        if ten_m and ten_m.end() < len(text):
            try:
                t_val = engine['_tenor'](ten_m[1])
                matched = {i['inquiry_id'] for i in active if (i.get('fields') or {}).get('tenor') == t_val}
                if matched:
                    named_sets.append(matched)
                text = text[ten_m.end():].lstrip()
                changed = True
                continue
            except Exception:  # noqa: BLE001
                pass
        acct_hit = None
        for inq in active:
            f = inq.get('fields') or {}
            for ak in ('our_account_raw', 'counterparty_account_raw'):
                name = str(f.get(ak) or '').strip()
                if name and text.startswith(name) and len(text) > len(name):
                    if acct_hit is None or len(name) > len(acct_hit[0]):
                        acct_hit = (name, inq['inquiry_id'])
        if acct_hit:
            matched = {
                i['inquiry_id'] for i in active
                if acct_hit[0] in ((i.get('fields') or {}).get('our_account_raw'), (i.get('fields') or {}).get('counterparty_account_raw'))
            }
            named_sets.append(matched)
            rest = text[len(acct_hit[0]):]
            rest = re.sub(r'^(?:这笔|那笔|本笔)?\s*[，,、:：\s]*', '', rest)
            text = rest.lstrip()
            changed = True
            continue
    target_ids = set.intersection(*named_sets) if named_sets else None
    return text, target_ids


def am_explicit_proposal_acceptance(message, state):
    pending = state.get('last_content') or {}
    if pending.get('kind') != 'proposal' or pending.get('proposal_kind') != 'modification':
        return False
    match = re.fullmatch(r'(?:确认|同意|接受)(?:这次|本次|这笔|上述|该)?(?:修改|调整|改动|改(量|金额|本金|期限|期))[。！! ]*',
                         _am_guard('cg_strip_broker')(message['raw_text']).strip())
    if not match:
        return False
    field = 'tenor' if match[1] in ('期限', '期') else 'amount_wan'
    ref, supplied, error = am_reference(message)
    return not error and (not supplied or ref == pending.get('message_id')) and (
        not match[1] or field in pending.get('terms', {}))


def am_ack_resolution(out, message, state, registry, engine):
    """应答语通用口径: an acknowledgement takes the meaning of the most recent content message.

    deal_intent   -> out['ack_resolution'] marks the deal confirmation (repo deal ledger reads it);
    modification  -> a modification still held for review on a unique target takes effect;
                     with an explicit deal word ("好的，成交"/"可以，done"), it also confirms the deal;
    other / none  -> no business effect.
    """
    analysis = out.get('message_analysis') or {}
    if analysis.get('target_resolution') == 'explicit_all' and analysis.get('ack_resolution'):
        return analysis['ack_resolution']
    raw = message.get('raw_text') or ''
    if _am_guard('cg_is_single_term_ack')(raw):
        return None  # 单要素应答（利率OK/金额没问题）: never a confirmation, never a review release
    ack_deal = False
    if not _am_guard('cg_is_ack')(raw) and not am_explicit_proposal_acceptance(message, state):
        # "好的，成交" / "可以，done" / "好的，这笔成交" / "第一笔，成交" / "华夏合盈46号，成交" / "7D，成交"
        # 剥离前导应答与目标指代后统一走提议方自确认门闩，不能绕过自确认校验。
        deal_text, named_ids = _am_strip_ack_and_target_prefix(raw, state, engine)
        context = state.get('last_content') or {}
        ctx_iid = context.get('inquiry_id')
        if not ctx_iid and context.get('quote_id'):
            rec = (registry if registry is not None else (state.get('business_quotes') or {})).get(context['quote_id']) or {}
            ctx_iid = rec.get('entity_id') if rec.get('entity_type') == 'inquiry' else None
        target_compatible = named_ids is None or (ctx_iid is not None and ctx_iid in named_ids)
        if not (context.get('kind') in ('proposal', 'modification', 'deal_intent')
                and target_compatible
                and (_am_guard('cg_is_ack_deal')(raw) or (deal_text and _am_guard('cg_is_ack_deal')(deal_text)))):
            return None
        ack_deal = True
        if context.get('kind') == 'proposal':
            iid = context.get('inquiry_id')
            if any(isinstance(c, dict) and c.get('event_type') in ('open', 'update', 'cancel') and c.get('inquiry_id') in (None, iid) for c in out.get('changes', [])):
                return None
            resolution = {'kind': 'proposal', 'context_message_id': context.get('message_id'), 'effect': 'none', 'accepted_by': 'ack_deal'}
            return am_accept_proposal(out, message, state, registry if registry is not None else am_sync(state), engine, context, resolution)
    if any(c.get('event_type') in ('open', 'update', 'cancel', 'quote') for c in out.get('changes', []) if isinstance(c, dict)):
        return None  # the message carried business content after all (e.g. an answered amount question)
    context = state.get('last_content') or {}
    if registry is None:
        registry = am_sync(state)
    kind = context.get('kind') or 'none'
    resolution = {'kind': kind, 'context_message_id': context.get('message_id'), 'effect': 'none'}
    if ack_deal:
        resolution['accepted_by'] = 'ack_deal'
    if kind == 'deal_intent':
        src = (state.get('sources') or {}).get(context.get('message_id')) or {}
        prop_dir = context.get('proposer_direction') or src.get('message_direction')
        prop_id = context.get('proposer_id') or src.get('sender_id')
        if (prop_dir and message.get('message_direction') == prop_dir) or (prop_id and message.get('sender_id') == prop_id):
            resolution['effect'] = 'proposer_self_ack'
            return resolution
        target = next((i for i in state.get('inquiries', []) if i.get('inquiry_id') == context.get('inquiry_id') and i.get('status') != 'cancelled'), None)
        if target is not None and am_response_allowed(message, state, context, target):
            resolution.update(effect='deal_confirmed', inquiry_id=target['inquiry_id'])
        return resolution
    if kind == 'proposal':
        return am_accept_proposal(out, message, state, registry, engine, context, resolution)
    if kind != 'modification':
        return resolution
    record = registry.get(context.get('quote_id'))
    if not record or record.get('entity_type') != 'inquiry' or record.get('review_status') != 'needs_clarification':
        resolution['effect'] = 'already_applied' if record else 'none'
        # 明确修改已在提议轮直接生效。对方纯应答时只确认修改不生新成交；若同时带明确成交词则一并确认成交。
        if record and record.get('entity_type') == 'inquiry':
            source = (state.get('sources') or {}).get(context.get('message_id')) or {}
            inquiry = next((i for i in state.get('inquiries') or []
                            if i.get('inquiry_id') == record.get('entity_id') and i.get('status') != 'cancelled'), None)
            if (inquiry and inquiry.get('updated_message_id') == context.get('message_id')
                    and source.get('message_direction') != message.get('message_direction')
                    and source.get('sender_id') != message.get('sender_id')
                    and am_response_allowed(message, state, context, inquiry)):
                resolution.update(inquiry_id=inquiry['inquiry_id'], quote_id=record['quote_id'])
                if ack_deal:
                    resolution['effect'] = 'deal_confirmed'
            elif ack_deal and source and (
                source.get('message_direction') == message.get('message_direction')
                or (source.get('sender_id') and source.get('sender_id') == message.get('sender_id'))
            ):
                # 已直接生效的修改不再等待该方确认。独立报成交交给成交账本按唯一目标、
                # 四项要素和配置核验，不把上次修改的目标直接授予本轮。
                if (inquiry and inquiry.get('updated_message_id') == context.get('message_id')
                        and record.get('review_status') == 'not_required'
                        and inquiry['inquiry_id'] not in (state.get('blocked_inquiries') or {})
                        and not inquiry.get('issues') and am_response_allowed(message, state, context, inquiry)
                        and _am_guard('cg_standalone_oral_report')(raw)):
                    return None
                resolution['effect'] = 'proposer_self_ack'
        return resolution
    source = (state.get('sources') or {}).get(context.get('message_id')) or {}
    if source and (
        source.get('message_direction') == message.get('message_direction')
        or (source.get('sender_id') and source.get('sender_id') == message.get('sender_id'))
    ):
        resolution['effect'] = 'proposer_self_ack'
        return resolution
    blocked = state.setdefault('blocked_inquiries', {})
    iid = record['entity_id']
    inq = next((i for i in state.get('inquiries', []) if i.get('inquiry_id') == iid), None)
    held_by = blocked.get(iid)
    if (inq is None or inq.get('status') == 'cancelled' or held_by not in (None, context.get('message_id'))
            or not am_response_allowed(message, state, context, inq)):
        return resolution  # held by another (e.g. ambiguous) message: an acknowledgement cannot pick the target
    if 'AMENDMENT_REVIEW_REQUIRED' not in inq.get('issues', []):
        return resolution  # nothing was proposed (invalid values); nothing to confirm
    held = state.get('amendment_messages', {}).get(held_by, {})
    if any(set(p.get('issues', [])) - {'AMENDMENT_REVIEW_REQUIRED'} for p in held.get('amendment_results', [])):
        return resolution  # 含无效字段或冲突的候选，不能由一句应答部分转正。
    before = copy.deepcopy(record.get('baseline_fields') or {})
    # 一笔询价可累积多轮待核字段，blocked_inquiries 只记最近的消息。
    # 短答的范围取决于各字段的实际来源。旧候选仍在时保留确认范围，整笔继续待核。
    changed = {k for k in AM_FIELDS if before.get(k) != record['fields'].get(k)}
    if changed & {'amount_wan', 'rate_pct'} and not am_complete_numeric_change(source.get('raw_text') or '', engine):
        resolution['effect'] = 'target_held'
        return resolution
    proofs = inq.get('field_sources') or {}
    current = {k for k in changed if context['message_id'] in ((proofs.get(k) or {}).get('message_ids') or [])}
    if changed - current:
        resolution.update(effect='target_held', inquiry_id=iid, quote_id=record['quote_id'],
                          acknowledged_fields=sorted(current), pending_fields=sorted(changed - current))
        out['processing_status'] = 'needs_clarification'
        out.setdefault('issues', []).append({'message_id': message['message_id'],
                                               'code': 'PENDING_AMENDMENTS_MULTIPLE_SOURCES'})
        return resolution
    blocked.pop(iid, None)
    inq['issues'] = [x for x in inq.get('issues', []) if x not in ('AMENDMENT_REVIEW_REQUIRED', 'UNAPPLIED_MESSAGE_REQUIRES_REVIEW')]
    inq.pop('review_status', None)
    inq['fields'] = copy.deepcopy(record['fields'])
    for key, proof in (inq.get('field_sources') or {}).items():
        if isinstance(proof, dict) and proof.get('kind') == 'review_required_candidate':
            proof['kind'] = 'ack_confirmed_amendment'
    record['review_status'] = 'not_required'
    record.pop('baseline_fields', None)
    engine['_confirm'](inq)
    inq['version'] = inq.get('version', 0) + 1
    inq['updated_message_id'] = message['message_id']
    ops = [{'field': k, 'operation': 'set', 'old_value': before.get(k), 'delta': None, 'new_value': v, 'unit': '字段值'}
           for k, v in record['fields'].items() if k in AM_FIELDS and before and before.get(k) != v]
    out.setdefault('amendment_results', []).append({'message_id': message['message_id'], 'quote_id': record['quote_id'], 'base_version': record.get('version'),
        'version': record.get('version'), 'operations': ops, 'candidate_fields': copy.deepcopy(record['fields']), 'processing_status': 'applied',
        'applied_to_candidate': False, 'review_required': False, 'source': 'ack_confirmation', 'confirmed_message_id': context.get('message_id'), 'issues': []})
    for cur_item in out.get('current_results', []):
        if cur_item.get('inquiry_id') == iid:
            cur_item.update({k: copy.deepcopy(inq[k]) for k in ('fields', 'status', 'issues', 'missing_fields') if k in inq})
            cur_item.pop('review_status', None)
    resolution.update(effect='deal_confirmed' if ack_deal else 'modification_applied',
                      inquiry_id=iid, quote_id=record['quote_id'])
    if out.get('processing_status') == 'needs_clarification' and not any(
            i.get('inquiry_id') in blocked for i in state.get('inquiries', []) if i.get('status') != 'cancelled'):
        out['processing_status'] = 'ok'
    return resolution


def am_response_allowed(message, state, context, inquiry):
    bound = _am_guard('cg_bound_participant')
    if not bound(inquiry, message):
        return False
    source = state.get('sources', {}).get(context.get('message_id')) or {}
    if (not source or source.get('source_text_complete') is False or message.get('source_text_complete') is False
            or source.get('privacy_filtered')):
        return False
    origin = {'sender_id': context.get('proposer_id') or source.get('sender_id'),
              'message_direction': context.get('proposer_direction') or source.get('message_direction'),
              'conversation_type': message.get('conversation_type')}
    if not bound(inquiry, origin):
        return False
    ref, supplied, error = am_reference(message)
    return not error and (not supplied or ref == context.get('message_id')
                          or inquiry.get('business_quote_id') in state.get('message_quote_links', {}).get(ref, []))


def am_accept_proposal(out, message, state, registry, engine, context, resolution):
    """待应答提议: the other side's acknowledgement puts the proposed terms into effect (audit kept)."""
    resolution['proposal_message_id'] = context.get('message_id')
    proposed = state.get('sources', {}).get(context.get('message_id')) or {}
    if (message.get('message_direction') in (context.get('proposer_direction'), proposed.get('message_direction'))
            or message.get('sender_id') in (context.get('proposer_id'), proposed.get('sender_id'))):
        resolution['effect'] = 'proposer_self_ack'
        return resolution
    iid = context.get('inquiry_id')
    inq = next((i for i in state.get('inquiries', []) if i.get('inquiry_id') == iid and i.get('status') != 'cancelled'), None)
    if inq is None:
        return resolution
    if context.get('target_version') is not None and context['target_version'] != inq.get('version'):
        resolution['effect'] = 'target_held'
        return resolution
    if context.get('source_quote_id'):
        source = next((q for q in state.get('quotes', []) if q['quote_id'] == context['source_quote_id']), None)
        if (not source or source.get('version', 1) != context.get('source_quote_version')
                or not engine['_quote_amount_eligible'](source, (context.get('terms') or {}).get(
                    'amount_wan', inq['fields'].get('amount_wan')), engine['_pledge_evidence'](inq, state, proposed))):
            resolution['effect'] = 'target_held'
            return resolution
    if not am_response_allowed(message, state, context, inq):
        resolution['effect'] = 'target_held'
        return resolution
    if iid in state.get('blocked_inquiries', {}):
        resolution['effect'] = 'target_held'
        return resolution
    terms = context.get('terms') or {}
    raw = proposed.get('raw_text') or ''
    if (not terms or not set(terms) <= {'amount_wan', 'rate_pct', 'tenor'}
            or ('amount_wan' in terms and terms['amount_wan'] not in engine['_amounts'](raw))
            or ('rate_pct' in terms and terms['rate_pct'] not in engine['_rates'](raw)
                and not _am_guard('CG_RATE_SHORTHAND').match(raw))
            or not engine['_exact_money_terms'](raw,
                [terms['amount_wan']] if 'amount_wan' in terms else [],
                [terms['rate_pct']] if 'rate_pct' in terms else [])):
        resolution['effect'] = 'target_held'
        return resolution
    changed = {k: v for k, v in terms.items() if inq['fields'].get(k) != v}
    if not changed:
        if context.get('proposal_kind', context.get('kind')) == 'deal' or resolution.get('accepted_by') == 'ack_deal':
            resolution.update(effect='deal_confirmed', inquiry_id=iid)
        else:
            resolution.update(effect='already_applied', inquiry_id=iid)
        return resolution
    record = next((r for r in registry.values() if r.get('entity_type') == 'inquiry' and r.get('entity_id') == iid), None)
    if record is None or record.get('review_status') == 'needs_clarification':
        resolution['effect'] = 'target_held'
        return resolution
    computed = [{'field': k, 'operation': 'set', 'old_value': inq['fields'].get(k), 'delta': None, 'new_value': v,
                 'unit': '万元' if k == 'amount_wan' else '%' if k == 'rate_pct' else '期限'} for k, v in changed.items()]
    for op in computed:
        if op['field'] == 'amount_wan':
            op['amount_parts_wan'] = next((parts for _, _, total, parts in engine['_amount_sums'](proposed['raw_text'])
                                           if total == op['new_value']), [])
    changes = am_direct_apply(state, record, computed, message, engine, proposal_id=context['message_id'])
    out.setdefault('changes', []).extend(changes)
    out.setdefault('amendment_results', []).append({'message_id': message['message_id'], 'quote_id': record['quote_id'], 'base_version': record.get('version'),
        'version': record.get('version'), 'operations': computed, 'candidate_fields': copy.deepcopy(record['fields']), 'processing_status': 'applied',
        'applied_to_candidate': False, 'review_required': False, 'source': 'ack_confirmation', 'confirmed_message_id': context.get('message_id'), 'issues': []})
    current = {c.get('inquiry_id'): c for c in out.get('current_results', [])}
    if iid in current:
        current[iid].update(copy.deepcopy(inq))
    else:
        out.setdefault('current_results', []).append(copy.deepcopy(inq))
    effect = 'deal_confirmed' if resolution.get('accepted_by') == 'ack_deal' else 'proposal_applied'
    resolution.update(effect=effect, inquiry_id=iid, quote_id=record['quote_id'], terms=changed)
    return resolution


def am_explicit_numeric_ops(ops, message, inquiry, state, engine):
    """M4: every changed value is a number/tenor written in this message and the target is unique."""
    raw = message.get('raw_text') or ''
    fields = {op['field'] for op in ops}
    if not ops or not fields <= set(AM_DIRECT_FIELDS) | set(AM_ACCOUNT_DIRECT_FIELDS):
        return False
    for op in ops:
        value = op.get('new_value')
        if op['field'] in AM_ACCOUNT_DIRECT_FIELDS:
            if not am_explicit_account_op(op, message):
                return False
            continue
        if op['field'] == 'rate_pct' and value is None and 'tenor' in fields:
            continue  # a price cleared by a tenor change is derived, not asserted
        try:
            if op['field'] == 'amount_wan':
                amounts = engine['_amounts'](raw)
                ok = any(abs(float(x) - float(value)) < 1e-8 for x in amounts)
                old = op.get('old_value')
                # "我加300w": an explicit increment/decrement of the current amount.
                if not ok and isinstance(old, (int, float)) and not isinstance(old, bool) and re.search(r'加|减|追加|少', raw):
                    ok = any(abs(abs(float(value) - float(old)) - abs(float(x))) < 1e-8 for x in amounts)
            elif op['field'] == 'rate_pct':
                ok = any(abs(float(x) - float(value)) < 1e-8 for x in engine['_rates'](raw))
            else:
                ok = value in engine['_source_tenors'](raw)
        except (TypeError, ValueError, KeyError, Exception):  # noqa: BLE001
            ok = False
        if not ok:
            return False
    active = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    named = any(isinstance(inquiry['fields'].get(k), str) and inquiry['fields'].get(k) and inquiry['fields'][k] in raw
                for k in ('our_account_raw', 'counterparty_account_raw'))
    record_view = {'entity_id': inquiry.get('inquiry_id'), 'fields': inquiry.get('fields') or {}}
    ordinal = am_explicit_reference(record_view, message, state)
    try:
        tenors = engine['_source_tenors'](raw)
    except Exception:  # noqa: BLE001
        tenors = set()
    by_tenor = inquiry['fields'].get('tenor') in tenors and len([i for i in active if i['fields'].get('tenor') == inquiry['fields'].get('tenor')]) == 1 and 'tenor' not in fields
    focused = bool(re.search(r'这笔|本笔|该笔|当前这笔', raw)) and state.get('focus_id') == inquiry.get('inquiry_id')
    return len(active) == 1 or named or ordinal or by_tenor or focused or bool(message.get('reply_to_message_id'))


def am_finalize(out,message):
    state=out['state'];registry=state.setdefault('business_quotes',{});blocked_inqs=state.get('blocked_inquiries',{})
    analysis = out.get('message_analysis') or {}
    # 未接纳的消息不能确认待定提议，也不能改变留给下一轮的焦点或字段来源。
    mid = message.get('message_id')
    if (out.get('processing_status') in ('duplicate', 'security_blocked') or out.get('privacy_filtered')
            or analysis.get('target_resolution') in ('MESSAGE_ID_CONTENT_CONFLICT', 'LATE_MESSAGE_REPLAY_REQUIRED')
            or any(p.get('message_id') == mid and p.get('code') in ('MESSAGE_ID_CONTENT_CONFLICT', 'LATE_MESSAGE_REPLAY_REQUIRED')
                   for p in out.get('issues') or [])):
        out.setdefault('message_analysis', {'intent': 'OTHER', 'target_quote_id': None,
                       'target_resolution': 'not_applied', 'candidate_quote_ids': [],
                       'reply_to_message_id': message.get('reply_to_message_id')})
        out.setdefault('business_records', copy.deepcopy(list(registry.values())))
        out.setdefault('amendment_results', [])
        out.setdefault('message_intents', [])
        return out
    if analysis.get('observation_only') or analysis.get('collateral_only'):
        # 非交易事实会打断上一轮提议，但不构成复述、解锁或确认。保持资金快照不变。
        if out.get('processing_status') != 'duplicate' and state.get('last_message_id') == message.get('message_id'):
            if analysis.get('collateral_only') and mid in state.get('sources', {}):
                state['sources'][mid]['collateral_only'] = True
            state['last_content'] = {'kind': 'other', 'message_id': message['message_id']}
            state['ack_proposals'] = [p for p in state.get('ack_proposals', []) if p.get('kind') != 'proposal']
        out['business_records'] = copy.deepcopy(list(registry.values()))
        out.setdefault('amendment_results', [])
        out.setdefault('message_intents', [])
        return out
    engine=_am_engine()
    is_ack=am_ack_resolution(out,message,state,None,engine)
    blocked_inqs=state.get('blocked_inquiries',{})
    # A model-originated update must follow the same review policy as lexical amendments.
    if 'message_analysis' not in out:
        for change in out.get('changes',[]):
            if change.get('event_type')!='update' or change.get('amendment_direct'):continue
            iid=change.get('inquiry_id')
            record=next((r for r in registry.values() if r['entity_id']==iid),None)
            fresh=False
            if not record:
                # A state built without business records (direct apply_events) still gets the M4 audit.
                registry=am_sync(state);record=next((r for r in registry.values() if r['entity_id']==iid),None);fresh=True
            if not record:continue
            inq_obj=next((i for i in state.get('inquiries',[]) if i.get('inquiry_id')==iid),None)
            if record.get('review_status')=='needs_clarification' and iid not in blocked_inqs and (inq_obj is not None and 'AMENDMENT_REVIEW_REQUIRED' not in inq_obj.get('issues',[])):
                continue
            patch=change.get('revision',{}).get('changed_fields',{});candidate=copy.deepcopy(record['fields']);ops=[]
            for field,delta in patch.items():
                if field not in AM_FIELDS or not isinstance(delta,dict) or 'new' not in delta:continue
                previous=delta.get('old',candidate.get(field)) if isinstance(delta,dict) else candidate.get(field);candidate[field]=delta['new']
                if field=='amount_wan' and previous!=delta['new'] and ('amount_parts_wan' in candidate or
                        (inq_obj and inq_obj.get('fields', {}).get('amount_parts_wan'))):
                    candidate['amount_parts_wan']=list((inq_obj.get('fields') or {}).get('amount_parts_wan') or []) if inq_obj else []
                if previous is not None and previous!=delta['new']:
                    ops.append({'field':field,'operation':'set','old_value':previous,'delta':None,'new_value':delta['new'],'unit':'万元' if field=='amount_wan' else '%' if field=='rate_pct' else '字段值'})
            if ops:
                if inq_obj is not None and iid not in blocked_inqs and am_explicit_numeric_ops(ops,message,inq_obj,state,engine):
                    # M4: explicit numeric update with a unique target is applied without review (audit kept).
                    # A record still held by an ambiguity that this message resolved takes the new value as well.
                    record['fields']=candidate;record['review_status']='not_required';record.pop('baseline_fields',None)
                    inq_obj.pop('review_status',None)
                    out.setdefault('amendment_results',[]).append({'message_id':message['message_id'],'quote_id':record['quote_id'],'base_version':record.get('version'),'version':record.get('version'),'operations':ops,'candidate_fields':candidate,'processing_status':'applied','applied_to_candidate':False,'review_required':False,'source':'model','issues':[]})
                    continue
                if fresh:continue
                version=record['version'];am_apply_candidate(state,record,candidate,message)
                out['processing_status']='needs_clarification'
                out.setdefault('amendment_results',[]).append({'message_id':message['message_id'],'quote_id':record['quote_id'],'base_version':version,'version':record['version'],'operations':ops,'candidate_fields':candidate,'processing_status':'needs_clarification','applied_to_candidate':True,'issues':['AMENDMENT_REVIEW_REQUIRED']})
                out['message_analysis']={'intent':'MODIFY','target_quote_id':record['quote_id'],'candidate_quote_ids':[record['quote_id']],'target_resolution':'validated_model_event','reply_to_message_id':None}
            elif record['review_status']=='needs_clarification':record['fields']=candidate
    newly_amended_qids={p.get('quote_id') for p in (out.get('amendment_results') or []) if p.get('quote_id') and p.get('source')!='model'}
    if out.get('message_analysis',{}).get('intent')=='MODIFY' and out['message_analysis'].get('target_quote_id'):
        newly_amended_qids.add(out['message_analysis']['target_quote_id'])
    blocked_inqs=state.get('blocked_inquiries',{})
    # M4: a complete restatement (amount, tenor, rate and instruction account) confirms a held inquiry.
    for inq in state.get('inquiries',[]):
        iid=inq.get('inquiry_id')
        if inq.get('status')=='cancelled':continue
        qid=inq.get('business_quote_id')
        rec=registry.get(qid) if qid else next((r for r in registry.values() if r.get('entity_type')=='inquiry' and r.get('entity_id')==iid),None)
        held=iid in blocked_inqs or 'AMENDMENT_REVIEW_REQUIRED' in inq.get('issues',[]) or (rec is not None and rec.get('review_status')=='needs_clarification')
        if not held or not _am_full_restatement(inq,message,engine):continue
        blocked_inqs.pop(iid,None)
        inq['issues']=[x for x in inq.get('issues',[]) if x not in ('AMENDMENT_REVIEW_REQUIRED','UNAPPLIED_MESSAGE_REQUIRES_REVIEW')]
        inq.pop('review_status',None)
        if rec is not None:
            rec['review_status']='not_required';rec['fields']=copy.deepcopy(inq['fields']);rec.pop('baseline_fields',None)
            newly_amended_qids.discard(rec.get('quote_id'))
        engine['_confirm'](inq)
        for cur_item in out.get('current_results',[]):
            if cur_item.get('inquiry_id')==iid:
                cur_item.update({k:copy.deepcopy(inq[k]) for k in ('fields','status','issues','missing_fields') if k in inq})
                cur_item.pop('review_status',None)
        out.setdefault('restatement_confirmed_inquiry_ids',[]).append(iid)
    if out.get('restatement_confirmed_inquiry_ids') and out.get('processing_status')=='needs_clarification' and not any(
            i.get('inquiry_id') in blocked_inqs for i in state.get('inquiries',[]) if i.get('status')!='cancelled'):
        out['processing_status']='ok'
    for inq in state.get('inquiries',[]):
        iid=inq.get('inquiry_id')
        qid=inq.get('business_quote_id')
        rec=registry.get(qid) if qid else next((r for r in registry.values() if r.get('entity_type')=='inquiry' and r.get('entity_id')==iid),None)
        if (
            rec is not None
            and rec.get('review_status')=='needs_clarification'
            and rec.get('quote_id') not in newly_amended_qids
            and iid not in blocked_inqs
            and 'AMENDMENT_REVIEW_REQUIRED' not in inq.get('issues',[])
        ):
            rec['review_status']='not_required'
            rec['fields']=copy.deepcopy(inq['fields'])
            rec.pop('baseline_fields',None)
            inq.pop('review_status',None)
            for cur_item in out.get('current_results',[]):
                if cur_item.get('inquiry_id')==iid:
                    cur_item.pop('review_status',None)
                    cur_item['fields']=copy.deepcopy(inq['fields'])
    registry=am_sync(state);links=state['message_quote_links'];ids=[]
    for change in out.get('changes',[]):
        entity=change.get('inquiry_id') or change.get('quote_id')
        for qid,record in registry.items():
            if entity in (record['entity_id'],qid):ids.append(qid)
    if ids:
        links[message['message_id']]=list(dict.fromkeys(ids))
        if analysis.get('quote_withdrawal'):
            if 'active_offer_ids' in state:
                group = [qid for qid in state['active_offer_ids'] if registry.get(qid, {}).get('active')]
                state['active_offer_ids'] = group
                state['active_business_quote_id'] = group[0] if len(group) == 1 else None
        elif out.get('quote_results') and all(registry[k]['entity_type'] == 'quote' for k in ids):
            group = links[message['message_id']]
            state['active_offer_ids'] = group[:]
            state['active_business_quote_id'] = group[0] if len(group) == 1 else None
            state['sources'][message['message_id']]['offer_quote_order'] = group[:]
        else:
            if len(set(ids))==1:state['active_business_quote_id']=ids[0]
            state.pop('active_offer_ids', None)
    # Legacy event extraction also exposes business intent; an empty collateral intent is not CHAT.
    if 'message_analysis' not in out:
        kinds={c.get('event_type') for c in out.get('changes',[])}
        intent='NEW_INQUIRY' if 'open' in kinds else 'NEW_QUOTE' if 'quote' in kinds else 'SUPPLEMENT' if 'update' in kinds else 'CANCEL' if 'cancel' in kinds else 'OTHER'
        out['message_analysis']={'intent':intent,'target_quote_id':ids[0] if len(set(ids))==1 else None,'candidate_quote_ids':list(dict.fromkeys(ids)),'target_resolution':'event_sources','reply_to_message_id':message.get('reply_to_message_id')}
        out['amendment_results']=[p for p in out.get('amendment_results',[]) if p.get('source') in ('model','ack_confirmation') and p.get('processing_status')=='applied']
    for proposal in out.get('amendment_results',[]):
        record=registry.get(proposal.get('quote_id'))
        if record and record['entity_type']=='quote' and not any(q.get('quote_id')==record['entity_id'] for q in out.get('quote_results',[])):
            item=next((q for q in state['quotes'] if q['quote_id']==record['entity_id']),None)
            if item:out.setdefault('quote_results',[]).append(copy.deepcopy(item))
    for arr,kind in [('current_results','inquiry'),('quote_results','quote')]:
        for item in out.get(arr,[]):
            entity=item.get('inquiry_id') if kind=='inquiry' else item.get('quote_id')
            record=next((r for r in registry.values() if r['entity_type']==kind and r['entity_id']==entity),None)
            if record:
                if kind=='quote':item['quote_snapshot_id']=entity
                item['quote_id']=record['quote_id'];item['quote_version']=record['version']
                if record['review_status']=='needs_clarification':
                    item['fields']=copy.deepcopy(record['fields']);item['review_status']='needs_clarification'
                    if kind=='inquiry' and item.get('status')!='cancelled':item['status']='needs_clarification'
    out['final_results']=[r for r in out.get('current_results',[]) if r.get('status')=='confirmed']
    out['business_records']=copy.deepcopy(list(registry.values()))
    out['message_intents']=list(dict.fromkeys(out.get('message_intents',[])+([out['message_analysis']['intent']] if out['message_analysis']['intent']!='OTHER' else [])))
    # 应答语口径: remember the most recent content message (acknowledgements and decoration never replace it).
    if not is_ack:
        # Only a message the state actually recorded may become the context (a rolled-back message leaves state untouched).
        entry=(out['message_analysis'].get('collective_proposal') or _am_guard('cg_content_kind')(message,out,state)
               if state.get('last_message_id')==message.get('message_id') else None)
        if entry is not None:
            state['last_content']=entry
            if not entry.get('via_target_message_id'):
                # Any new content makes earlier pending proposals lapse (only an acknowledgement can accept them).
                state['ack_proposals']=[p for p in state.get('ack_proposals',[]) if p.get('kind')!='proposal']
            # Per-target proposal history: a later message naming only that target points an acknowledgement back here.
            if entry.get('kind') in ('deal_intent','modification','proposal') and not entry.get('via_target_message_id'):
                iid=entry.get('inquiry_id')
                if not iid and entry.get('quote_id'):
                    rec=state.get('business_quotes',{}).get(entry['quote_id']) or {}
                    iid=rec.get('entity_id') if rec.get('entity_type')=='inquiry' else None
                if iid:
                    state['ack_proposals']=(state.get('ack_proposals',[])+[dict(entry,inquiry_id=iid)])[-20:]
    else:
        out['message_analysis']['ack_resolution']=is_ack
        if is_ack.get('pending_fields'):
            out['message_analysis']['target_warning'] = '本轮应答未覆盖此前待核的修改，请核对整笔要素'
        eff = is_ack.get('effect')
        if (eff in ('proposal_applied', 'modification_applied', 'deal_confirmed')
                or (eff == 'already_applied' and is_ack.get('inquiry_id'))):
            consumed_mid = is_ack.get('context_message_id')
            consumed_iid = is_ack.get('inquiry_id')
            state['last_content'] = {'kind': 'other', 'message_id': message['message_id']}
            if consumed_mid or consumed_iid:
                state['ack_proposals'] = [
                    p for p in state.get('ack_proposals', [])
                    if not (
                        (consumed_mid and p.get('message_id') == consumed_mid)
                        or (consumed_iid and p.get('inquiry_id') == consumed_iid and p.get('kind') == is_ack.get('kind'))
                    )
                ]
    return out
