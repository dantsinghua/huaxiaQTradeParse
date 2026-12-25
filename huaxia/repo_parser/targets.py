"""多档资金报价的归属核验。沿用工作流的报价、修订和应答协议，不重发消息。"""
from __future__ import annotations

from copy import deepcopy
import re

if 'apply_events' in globals():
    class _InlinedContextEngineProxy:
        def __getattr__(self, name):
            return globals()[name]

    engine = _InlinedContextEngineProxy()
else:
    from huaxia import context_engine as engine
if 'am_finalize' not in globals():
    from huaxia.context_amendments import (
        am_finalize, am_instruction_issue, am_intent, am_new_inquiry_accounts, am_reference, am_reference_links, am_special,
    )
if 'cg_strip_broker' not in globals():
    from huaxia.context_guards import (
        CG_ORDINAL as _ORD, cg_account_shape_ok, cg_action_clauses, cg_deal_intent, cg_is_ack, cg_is_ack_deal,
        cg_negotiated_focus, cg_nonassertive_instruction, cg_ordinal as _ordinal, cg_partial_exception,
        cg_strip_broker, cg_target_selector as _selector,
    )
else:
    _ORD = CG_ORDINAL  # type: ignore[name-defined]
    _ordinal = cg_ordinal  # type: ignore[name-defined]
    _selector = cg_target_selector  # type: ignore[name-defined]
if 'FB_ACCOUNT' not in globals():
    from huaxia.funding_blocks import FB_ACCOUNT
if '_fb_dir_subject' not in globals():
    from huaxia.funding_blocks import _fb_dir_subject


def _target_dir_subject(seg, message, state=None):
    return _fb_dir_subject(seg, message, state)

_TENOR = re.compile(r'隔夜|O/N|(?<![A-Z])ON(?![A-Z])|[1-9]\d*\s*(?:个月|[DM天日月])', re.I)
_TAKE = re.compile(r'(?:我(?:方|们)?)?(?:要|来|借|拿|给我|收|接|融入|融出|出)\s*(.+?)[!！。~～]*', re.I)


def _taking_amount(action):
    match = _TAKE.fullmatch(action)
    if not match:
        return False
    spans = globals().get('amount_expression_spans')
    if spans is None:
        from huaxia.amount_expression import amount_expression_spans as spans
    body = match[1]
    valid, rejected = spans(body)
    return not rejected and len(valid) == 1 and valid[0][:2] == (0, len(body))
_REFUSED = re.compile(r'(?:不|别|取消|作废|撤回|没法|没要|未成交|待定|[?？]|吗|能否|如果|多少|再来|再借|再出|另开)')
_ACCOUNT = ('our_account_raw', 'counterparty_account_raw')
_PENDING = '引用或询价档位无法唯一确定，请核对'
_CONFLICT = '引用和消息中指定的询价档位不一致，请核对'
_REJECTED = {'LATE_MESSAGE_REPLAY_REQUIRED', 'MESSAGE_ID_CONTENT_CONFLICT'}
_OFFER_WITHDRAW = re.compile(r'撤(?:销|回|掉|下|了)?|取消|作废|停报|不报|收回|withdraw\b', re.I)


def money_effect_blocked(result):
    """未被上下文接纳的消息，后续补全和发报均不得将其作为新指令。"""
    analysis = result.get('message_analysis') or {}
    return bool(result.get('processing_status') in ('duplicate', 'security_blocked')
                or result.get('privacy_filtered') or analysis.get('target_warning') or analysis.get('observation_only')
                or analysis.get('target_resolution') in _REJECTED
                or any(issue.get('message_id') == result.get('message_id') and issue.get('code') in _REJECTED
                       for issue in result.get('issues') or []))


def pending_amendment(item, state):
    record = (state.get('business_quotes') or {}).get(item.get('business_quote_id') or item.get('quote_id')) or {}
    return (item.get('review_status') == 'needs_clarification'
            or record.get('review_status') == 'needs_clarification'
            or 'AMENDMENT_REVIEW_REQUIRED' in (item.get('issues') or []))


def inquiry_targets(message, state, result):
    """仅返回有依据的询价编号。引用、指名、档位及本轮实际修改范围须相交。"""
    analysis = result.get('message_analysis') or {}
    resolution = str(analysis.get('target_resolution') or '')
    if resolution.startswith(('REFERENCE_', 'TARGET_')) or money_effect_blocked(result):
        return set()
    live = {i['inquiry_id']: i for i in state.get('inquiries') or []
            if i.get('inquiry_id') and i.get('status') != 'cancelled'}
    targets = set(live)
    text = _action_clause(cg_strip_broker(message.get('raw_text') or ''))
    ref, supplied, error = am_reference(message)
    if error:
        return set()
    anchored = analysis.get('target_inquiry_ids') or []
    qid = analysis.get('target_quote_id') or message.get('target_quote_id')
    if anchored:
        targets.intersection_update(anchored)
    elif qid:
        targets.intersection_update(i for i, item in live.items()
                                    if qid in (item.get('business_quote_id'), source_quote_id(item)))
    elif supplied:
        linked = set((state.get('message_quote_links') or {}).get(ref) or [])
        targets.intersection_update(i for i, item in live.items()
                                    if item.get('business_quote_id') in linked or source_quote_id(item) in linked
                                    or ref in (item.get('created_message_id'), item.get('updated_message_id')))
    if not (supplied or anchored or qid):
        touched = {c['inquiry_id'] for c in result.get('changes') or [] if c.get('inquiry_id')
                   and c.get('event_type') in ('open', 'update')}
        if touched:
            targets.intersection_update(touched)
        else:
            selector = _selector(text)
            ordinals = {_ordinal(m[1] or m[0], len(live)) for m in _ORD.finditer(selector)}
            if ordinals:
                targets.intersection_update(i for n, i in enumerate(live, 1) if n in ordinals)
            named = {i for i, item in live.items()
                     if any((item.get('fields') or {}).get(k) and item['fields'][k] in selector for k in _ACCOUNT)}
            if named:
                targets.intersection_update(named)
            tenors = engine._source_tenors(selector)
            if tenors:
                targets.intersection_update(i for i, item in live.items() if (item.get('fields') or {}).get('tenor') in tenors)
    if message.get('conversation_type') == 'group' and message.get('message_direction') == 'received':
        targets = {i for i in targets if live[i].get('counterparty_sender_id') == message.get('sender_id')}
    if len(targets) > 1 and resolution != 'explicit_all' and not re.search(r'(?:全部|所有|全都|都|均|一起)(?:的|这|这几|两|[一二三四五六七八九十\d]+)?(?:笔|档)?\s*(?:成交|改|清算|押|发前台|done)', text, re.I):
        return set()
    return targets


def source_quote_id(item):
    """按解析器的显式来源回溯报价。多档同一消息不能仅凭消息编号配对。"""
    if item.get('inherited_price_invalid') or 'QUOTE_CONDITIONS_UNMET' in (item.get('issues') or []):
        return None
    if item.get('source_quote_id'):
        return item['source_quote_id']
    for version in (item, *reversed(item.get('history') or [])):
        proof = (version.get('field_sources') or {}).get('rate_pct') or {}
        if proof.get('kind') == 'matched_quote':
            return proof.get('quote_id')
    return None


def _action_clause(text):
    return ' '.join(cg_action_clauses(text))


def _reference_ids(message, before):
    ref, supplied, error = am_reference(message)
    if error:
        return [], error
    snapshot = message.get('reply_snapshot')
    if snapshot is not None:
        sid = snapshot.get('message_id') if isinstance(snapshot, dict) else None
        if not isinstance(sid, str) or not sid.strip() or (ref and sid != ref):
            return [], 'REFERENCE_ID_CONFLICT'
        ref, supplied = sid, True
    if not supplied:
        return None, ''
    source = (before.get('sources') or {}).get(ref)
    if not source or ref == message['message_id']:
        return [], 'REFERENCE_NOT_FOUND'
    if any(source.get(k) != message[k] for k in ('source_account_id', 'conversation_id')):
        return [], 'REFERENCE_SCOPE_MISMATCH'
    for data in (snapshot or {}, message.get('reply_reference') or {}):
        if any(data.get(k) and data[k] != source.get(k)
               for k in ('source_account_id', 'conversation_id', 'sender_id', 'message_direction')):
            return [], 'REFERENCE_SCOPE_MISMATCH'
        for key in ('raw_text', 'text', 'source_raw_text'):
            quoted = data.get(key)
            if quoted and (not isinstance(quoted, str) or quoted.strip() not in {
                    str(source.get(k) or '').strip() for k in ('raw_text', 'source_raw_text')}):
                return [], 'REFERENCE_TARGET_CONFLICT'
        if data.get('message_time'):
            try:
                if engine._instant(data) != engine._instant(source):
                    return [], 'REFERENCE_TARGET_CONFLICT'
            except (TypeError, ValueError, AttributeError, KeyError):
                return [], 'REFERENCE_INVALID'
    if engine._privacy_filtered(source) or source.get('source_text_complete') is False:
        return [], 'REFERENCE_UNRESOLVED'
    if engine._instant(source) > engine._instant(message):
        return [], 'REFERENCE_NOT_PRIOR'
    return am_reference_links(message, before, ref), ''


def _target_select(message, before, text, *, modifying, taking):
    """先限定来源组，再相交档位、期限和报价编号。原始顺序不随承接顺序变化。"""
    registry = before.get('business_quotes') or {}
    quotes = {q['quote_id']: q for q in before.get('quotes') or [] if q.get('quote_id')}
    inquiries = {i['inquiry_id']: i for i in before.get('inquiries') or [] if i.get('inquiry_id')}
    links = {}
    groups = {}
    for qid, quote in quotes.items():
        origin = quote.get('source_message_id')
        if origin:
            groups.setdefault(origin, []).append(qid)
    for iid, item in inquiries.items():
        origin = source_quote_id(item)
        if origin and item.get('status') != 'cancelled':
            links.setdefault(origin, []).append(iid)
    ref_ids, error = _reference_ids(message, before)
    if error:
        return None, error
    named = message.get('target_quote_id')
    if named is not None and (not isinstance(named, str) or named not in registry):
        return None, 'TARGET_NOT_FOUND'
    slot = message.get('target_ordinal')
    sources = _selector(text)
    ordinals = list(_ORD.finditer(sources))
    tenors = engine._source_tenors(sources)
    multi = [group for group in groups.values() if len(group) > 1]
    by_tenor = False
    if ref_ids is not None:
        candidates = list(dict.fromkeys(ref_ids))
        # 引用一条多档报价时直接按消息原始报价顺序编号。
        if len(candidates) > 1:
            candidates = next((group for group in multi if set(group) == set(candidates)), candidates)
        elif len(candidates) == 1 and ordinals and registry.get(candidates[0], {}).get('entity_type') == 'inquiry':
            # 单笔原消息上的“第 N 笔”仍须与会话中的实际询价次序一致。
            ordered = [i.get('business_quote_id') for i in inquiries.values() if i.get('status') != 'cancelled']
            if any(not 1 <= (n := _ordinal(m[1] or m[0], len(ordered))) <= len(ordered)
                   or ordered[n - 1] != candidates[0] for m in ordinals):
                return None, 'REFERENCE_TARGET_CONFLICT'
            ordinals = []
    elif named:
        if (ordinals or slot is not None) and registry[named].get('entity_type') == 'inquiry':
            candidates = [i.get('business_quote_id') for i in inquiries.values() if i.get('status') != 'cancelled']
        else:
            candidates = next((g for g in groups.values() if named in g), [named])
    elif (slot or ordinals) and multi:
        candidates = multi[-1]
    elif ordinals or slot:
        candidates = [i.get('business_quote_id') for i in inquiries.values() if i.get('status') != 'cancelled']
        if not candidates:
            candidates = list(quotes)
    elif multi:
        if not tenors and not taking and not modifying and not re.search(r'(?:那|这|的)(?:笔|档)', sources):
            return None, ''
        # 序号指一组中的位置，期限则在全部有效报价中找。后发的单档报价同样参与。
        by_tenor = bool(tenors)
        candidates = list(quotes) if by_tenor else multi[-1]
        if taking:
            subj = _target_dir_subject(cg_strip_broker(message.get('raw_text') or ''), message, before)
            direction = engine._direction_from_source(message, subj)
            candidates = [qid for qid in candidates
                          if quotes[qid].get('message_direction') != message.get('message_direction')
                          and (not direction or quotes[qid]['fields'].get('funding_direction') == direction)]
            if not any(not tenors or quotes[qid]['fields'].get('tenor') in tenors for qid in candidates):
                # 没有对应旧报价的独立新发言由工作流自行识别。
                return None, ''
        if not taking:
            # 尚未承接的其他询价也可能是目标，不能让最近一条多档报价抢走它。
            candidates = [*candidates, *(i.get('business_quote_id') for i in inquiries.values()
                                        if i.get('status') != 'cancelled' and source_quote_id(i) not in candidates)]
    else:
        return None, ''
    base = candidates
    if (ordinals or slot is not None) and base:
        # 传输裁剪可能移除已撤档，原消息的档位不能随剩余报价重新编号。
        origin = (quotes.get(base[0]) or {}).get('source_message_id')
        order = ((before.get('sources') or {}).get(origin) or {}).get('offer_quote_order')
        if order and set(base).issubset(order):
            base = order
    indexes = {_ordinal(m[1] or m[0], len(base)) for m in ordinals}
    if slot is not None:
        if type(slot) is not int:
            return None, 'TARGET_ID_INVALID'
        indexes.add(slot)
    if indexes:
        n = next(iter(indexes))
        if len(indexes) != 1 or not 1 <= n <= len(base):
            return None, 'TARGET_ORDINAL_INVALID'
        candidates = [base[n - 1]] if base[n - 1] in candidates else []
    if named:
        candidates = [k for k in candidates if k == named]
    if not candidates:
        return None, 'REFERENCE_TARGET_CONFLICT' if named else 'TARGET_NOT_FOUND'
    if len(tenors) > 1:
        return None, 'TARGET_AMBIGUOUS'
    names = {value for record in registry.values() if record.get('active') for field in _ACCOUNT
             if (value := (record.get('fields') or {}).get(field)) and value in sources}
    if re.search(r'(?:那|这|的)(?:笔|档)', sources):
        prices, amounts = engine._rates(sources), engine._amounts(sources)
    else:
        prices, amounts = [], []
    selected = []
    for qid in candidates:
        record = registry.get(qid)
        if not record or not record.get('active'):
            continue
        if any(record.get(k) != before.get(k) for k in ('source_account_id', 'conversation_id')):
            continue
        fields = record.get('fields') or {}
        if tenors and fields.get('tenor') not in tenors:
            continue
        unassigned_offer = taking and record['entity_type'] == 'quote' and not any(fields.get(k) for k in _ACCOUNT)
        if names and not unassigned_offer and not any(fields.get(k) in names for k in _ACCOUNT):
            continue
        if len(prices) == 1 and fields.get('rate_pct') != prices[0]:
            continue
        if len(amounts) == 1 and not taking and fields.get('amount_wan') != amounts[0]:
            continue
        if message.get('conversation_type') == 'group' and message.get('message_direction') == 'received':
            if record.get('counterparty_sender_id') != message.get('sender_id'):
                continue
        selected.append(record)
    if by_tenor and len(selected) > 1 and all(r['entity_type'] == 'quote' for r in selected):
        newest = max(engine._instant(quotes[r['entity_id']]) for r in selected)
        selected = [r for r in selected if engine._instant(quotes[r['entity_id']]) == newest]
    if taking and selected and all(quotes.get(r['entity_id'], {}).get('independent_offer') for r in selected):
        sizes = engine._amounts(text)
        if len(sizes) != 1:
            return None, 'TARGET_AMBIGUOUS'
        closed = engine._interrupted_quote_refs(before, message)
        selected = [r for r in selected if r['entity_id'] not in closed
                    and engine._quote_amount_eligible(quotes[r['entity_id']], sizes[0], text)]
        if not selected:
            return None, 'QUOTE_CONDITIONS_UNMET'
    if len(selected) != 1:
        return None, 'TARGET_AMBIGUOUS' if selected else 'REFERENCE_TARGET_CONFLICT'
    record = selected[0]
    # 承接后，对后续议价、确认优先取该档唯一关联的询价。引用原报价改报仍指向原档。
    if record['entity_type'] == 'quote':
        qid = record['entity_id']
        ref = am_reference(message)[0]
        if ref and any(link[0] == 'quote' and link[1] == qid and link[2] != quotes[qid].get('version', 1)
                       for link in (before.get('turn_links') or {}).get(ref, [])):
            return None, 'REFERENCE_TARGET_CONFLICT'
        children = links.get(qid, [])
        if children and not taking and (not modifying or ref_ids is None and not named):
            if len(children) != 1:
                return None, 'TARGET_AMBIGUOUS'
            record = registry.get(inquiries[children[0]].get('business_quote_id'))
            if not record or not record.get('active'):
                return None, 'TARGET_INACTIVE'
    return record, ''



def _unlinked_amount(message, before, result):
    """仅补户或利率不能把一笔无关的旧报量当成本笔新金额。"""
    changes = result.get('changes') or []
    if len(changes) != 1 or changes[0].get('event_type') != 'update':
        return False
    change = changes[0]
    revision = change.get('revision') or {}
    touched = revision.get('changed_fields') or {}
    sources = revision.get('field_sources') or {}
    amount = sources.get('amount_wan') or {}
    if (revision.get('status') != 'confirmed' or 'amount_wan' not in touched
            or amount.get('kind') != 'same_inquiry_context'):
        return False
    value = (revision.get('fields') or {}).get('amount_wan')
    if value in engine._amounts(message.get('raw_text') or ''):
        return False
    prior = next((q for q in before.get('inquiries') or [] if q.get('inquiry_id') == change.get('inquiry_id')), None)
    if not prior or (prior.get('fields') or {}).get('amount_wan') is not None:
        return False
    linked = {prior.get('created_message_id'), prior.get('updated_message_id')}
    ref, supplied, _ = am_reference(message)
    if supplied or message.get('reply_snapshot') is not None:
        _, invalid = _reference_ids(message, before)
        if invalid:
            return True
        linked.add(ref or (message.get('reply_snapshot') or {}).get('message_id'))
    for proof in (prior.get('field_sources') or {}).values():
        linked.update(proof.get('message_ids') or [])
    quotes = {prior.get('business_quote_id'), source_quote_id(prior)} - {None}
    for mid in amount.get('message_ids') or []:
        # 同时列出两条来源时，必须由与本笔有关的那条消息本身给出金额。
        source = (before.get('sources') or {}).get(mid) or {}
        if source.get('source_text_complete') is False or value not in engine._amounts(source.get('raw_text') or ''):
            continue
        if mid in linked or quotes.intersection((before.get('message_quote_links') or {}).get(mid) or []):
            return False
    return True


def _held(message, before, reason):
    """保留输入事实。歧义不能变更任何已有价格、数量、待确认对象或交易。"""
    out = engine.apply_events(message, before, [{'event_type': 'noop'}])
    state = out['state']
    if state.get('last_message_id') != message['message_id']:
        return out
    mid = message['message_id']
    state['last_content'] = {'message_id': mid, 'kind': 'other'}
    state['ack_proposals'] = [p for p in state.get('ack_proposals', []) if p.get('kind') != 'proposal']
    out['processing_status'] = 'needs_clarification'
    out['issues'].append({'message_id': mid, 'code': reason})
    out['message_analysis'] = {
        'intent': 'OTHER', 'target_quote_id': None, 'target_resolution': reason,
        'reply_to_message_id': am_reference(message)[0], 'candidate_quote_ids': [],
        'target_warning': _CONFLICT if reason == 'REFERENCE_TARGET_CONFLICT' else _PENDING,
    }
    if reason == 'UNLINKED_AMOUNT_SOURCE':
        out['message_analysis']['target_warning'] = '历史报量未关联到当前询价，请核实金额和对方户'
    out['message_intents'] = []
    out.setdefault('business_records', list((state.get('business_quotes') or {}).values()))
    out.setdefault('amendment_results', [])
    return out


def withdraw_funding_offer(message, state):
    """按原报价的来源和档位核验撤销。撤报价不联动已承接的询价和成交。"""
    raw = cg_strip_broker(message.get('raw_text') or '')
    if (not state.get('quotes') or not _OFFER_WITHDRAW.search(raw)
            or re.search(r'^\s*\[withdraw msg\]|成交|询价|撤单', raw, re.I)):
        return None
    ref, supplied, error = am_reference(message)
    snapshot = message.get('reply_snapshot')
    if isinstance(snapshot, dict):
        ref = ref or snapshot.get('message_id')
    named = message.get('target_quote_id')
    ids = (state.get('message_quote_links') or {}).get(ref) if isinstance(ref, str) else []
    quotes = {q['quote_id']: q for q in state['quotes']}
    # 未限定档位或引用的整体停报仍由历史停报规则处理，不能当作一笔失败的单档撤销。
    explicit = bool('档' in raw or message.get('target_ordinal') is not None
                    or (re.search(r'报价|行情', raw) and (_ORD.search(raw) or _TENOR.search(raw))))
    if not (explicit or (isinstance(named, str) and named in quotes) or any(k in quotes for k in ids or [])):
        return None
    mid = message['message_id']

    def hold(reason):
        out = _held(message, state, reason)
        if out['state'].get('last_message_id') == mid and mid not in state.get('seen_message_ids', []):
            out['state']['sources'][mid]['quote_withdrawal_checked'] = True
            out['message_analysis']['observation_only'] = True
        return out

    if error:
        return hold(error)
    if state.get('business_date') != engine._date(message):
        return hold('REFERENCE_SCOPE_MISMATCH')
    if message.get('source_text_complete') is False or engine._privacy_filtered(message):
        return hold('REFERENCE_UNRESOLVED')
    if cg_partial_exception(raw):
        return hold('TARGET_AMBIGUOUS')
    whole = (len(ids or []) > 1 and named is None and message.get('target_ordinal') is None
             and not (_ORD.search(raw) or _TENOR.search(raw))
             and re.search(r'报价|行情|全部|都|停报|不报', raw))
    # 必须整句只有明确的撤报价动作和定位词。条件、否定、问句、例外或混合操作不生效。
    action = _TENOR.sub('', _ORD.sub('', raw))
    action = re.sub(r'报价|行情|[这那]档|[\s，,。!！~～]', '', action)
    if whole:
        action = re.sub(r'这批|这条|这组|刚才|刚刚|前面|全部|全都|所有|都', '', action)
    if (cg_nonassertive_instruction(raw)
            or not re.fullmatch(r'(?:请|麻烦|把|将|先|已|已经|暂时|只|的)*(?:' + _OFFER_WITHDRAW.pattern
                                + r')(?:了|吧|哈)?', action, re.I)):
        return hold('TARGET_UNRESOLVED')
    if whole:
        # 引用整条行情的停报只阻断该来源后续承价，不为各档伪造逐笔撤单。
        linked, issue = _reference_ids(message, state)
        source = state['sources'].get(ref) or {}
        if issue or not linked or engine._date(source) != state['business_date']:
            return hold(issue or 'REFERENCE_SCOPE_MISMATCH')
        if (any(quotes.get(k, {}).get('source_message_id') != ref for k in linked)
                or any(q.get(k) != message[k] for q in [source, *(quotes[i] for i in linked)]
                       for k in ('sender_id', 'message_direction'))):
            return hold('REFERENCE_PARTICIPANT_MISMATCH')
        out = engine.apply_events(message, state, [{'event_type': 'noop'}])
        if out['processing_status'] == 'ok':
            out['state']['sources'][mid]['halted_offer_message_id'] = ref
            out['message_analysis'] = {'intent': 'OTHER', 'observation_only': True, 'reply_to_message_id': ref}
            if set(state.get('active_offer_ids') or []).intersection(linked):
                out['state']['active_offer_ids'] = []
                out['state']['active_business_quote_id'] = None
        return out
    selected = message
    if not (supplied or snapshot is not None or named is not None):
        origins = {q.get('source_message_id') for q in quotes.values()}
        if len(origins) != 1:
            return hold('TARGET_AMBIGUOUS')
        selected = dict(message, reply_to_message_id=next(iter(origins)))
    target, issue = _target_select(selected, state, raw, modifying=True, taking=False)
    if issue or not target or target['entity_type'] != 'quote':
        return hold(issue or 'REFERENCE_TARGET_CONFLICT')
    qid = target['entity_id']
    quote = quotes.get(qid)
    if (not quote or quote.get('status') in ('withdrawn', 'cancelled') or quote.get('superseded_by_quote_id')
            or quote.get('source_text_complete') is False or pending_amendment(quote, state)):
        return hold('TARGET_INACTIVE')
    origin = quote['source_message_id']
    source = (state.get('sources') or {}).get(origin)
    if (not source or (ref and ref != origin) or source.get('source_text_complete') is False
            or engine._privacy_filtered(source) or engine._date(source) != state['business_date']
            or target.get('business_date') != state['business_date'] or engine._date(quote) != state['business_date']
            or engine._instant(source) > engine._instant(message)
            or any(source.get(k) != message[k] for k in ('source_account_id', 'conversation_id'))):
        return hold('REFERENCE_SCOPE_MISMATCH')
    if any(q.get(k) != message[k] for q in (quote, source) for k in ('sender_id', 'message_direction')):
        return hold('REFERENCE_PARTICIPANT_MISMATCH')
    order = source.get('offer_quote_order') or [k for k, q in quotes.items() if q.get('source_message_id') == origin]
    if (len(order) > 1 and named is None and message.get('target_ordinal') is None
            and not _ORD.search(raw) and not engine._source_tenors(raw)):
        return hold('TARGET_AMBIGUOUS')
    out = engine.apply_events(message, state, [{'event_type': 'noop'}])
    if out['processing_status'] != 'ok':
        return out
    saved = out['state']
    saved['sources'][mid]['quote_withdrawal_checked'] = True
    saved['sources'][origin]['offer_quote_order'] = order
    item = next(q for q in saved['quotes'] if q['quote_id'] == qid)
    item.update(status='withdrawn', updated_message_id=mid, version=target['version'] + 1)
    out['quote_results'].append(deepcopy(item))
    out['changes'].append({'event_type': 'cancel', 'quote_id': qid})
    out['message_analysis'] = {
        'intent': 'CANCEL', 'quote_withdrawal': True, 'target_quote_id': target['quote_id'],
        'candidate_quote_ids': [target['quote_id']], 'reply_to_message_id': ref,
        'target_resolution': 'quoted_message' if ref else 'explicit_quote_id' if named else 'source_ordinal',
    }
    return out


def _take_quote(message, before, target):
    if before.get('business_date') != engine._date(message):
        return _held(message, before, 'CROSS_DAY_NEW_QUOTE')
    """按原工作流的事件归约器接量，只引用已选定且可用于该量的报价。"""
    quote = next((q for q in before['quotes'] if q['quote_id'] == target['entity_id']), None)
    if not quote or message['message_direction'] == quote.get('message_direction'):
        return None
    raw = cg_strip_broker(message['raw_text'])
    terms = quote.get('fields') or {}
    subj = _target_dir_subject(raw, message, before)
    explicit = engine._direction_from_source(message, subj)
    if terms.get('funding_direction') is None and not am_reference(message)[0]:
        return None
    if explicit and explicit != terms.get('funding_direction'):
        return _held(message, before, 'REFERENCE_TARGET_CONFLICT')
    accounts = {}
    is_local = (message['message_direction'] == 'sent') or (subj == 'local')
    if explicit:
        accounts = {k: v for k, v in am_new_inquiry_accounts(message, explicit, is_local=is_local).items()
                    if cg_account_shape_ok(v, before)}
        sender = FB_ACCOUNT.match(raw)
        if sender and cg_account_shape_ok(sender[1], before):
            slot = 'our_account_raw' if is_local else 'counterparty_account_raw'
            accounts[slot] = sender[1]
    body = raw
    for name in accounts.values():
        body = body.replace(name, ' ', 1)
    amounts, prices = engine._amounts(body), engine._rates(body)
    amount = amounts[0] if len(amounts) == 1 else None
    if (len(amounts) > 1 or len(prices) > 1 or not terms.get('tenor')
            or terms.get('funding_direction') not in ('借', '出')
            or quote.get('status') in ('withdrawn', 'cancelled') or quote.get('superseded_by_quote_id')
            or quote.get('source_text_complete') is False or quote.get('review_status') == 'needs_clarification'
            or quote['quote_id'] in engine._interrupted_quote_refs(before, message)
            or not engine._exact_money_terms(body, amounts, prices)
            or (amount is not None and not engine._quote_amount_eligible(quote, amount, raw))):
        return _held(message, before, 'QUOTE_CONDITIONS_UNMET')
    fields = {k: terms[k] for k in ('funding_direction', 'tenor')}
    evidence = {k: [quote['source_message_id']] for k in fields}
    if explicit:
        evidence['funding_direction'] = [message['message_id']]
    fields.update(accounts)
    evidence.update({k: [message['message_id']] for k in accounts})
    if amount is not None:
        fields['amount_wan'] = amount
        evidence['amount_wan'] = [message['message_id']]
    if prices or (terms.get('rate_pct') is not None and engine._quote_amount_eligible(quote, amount, raw)):
        fields['rate_pct'] = prices[0] if prices else terms['rate_pct']
        evidence['rate_pct'] = ([message['message_id']] if prices else
                                (quote.get('field_sources', {}).get('rate_pct') or {}).get('message_ids')
                                or [quote['source_message_id']])
    event = {'event_type': 'open', 'fields': fields, 'field_sources': evidence}
    if subj != 'sender':
        event['direction_subject'] = subj
    out = engine.apply_events(message, before, [event])
    if out.get('processing_status') != 'ok' or not out.get('changes'):
        reason = next((i.get('code') for i in out.get('issues') or []
                       if i.get('message_id') == message['message_id']), None)
        return _held(message, before, reason or 'TARGET_NOT_FOUND')
    iid = out['changes'][0]['inquiry_id']
    for entries in (out['state']['inquiries'], out.get('current_results', [])):
        for item in entries:
            if item.get('inquiry_id') == iid:
                item['source_quote_id'] = quote['quote_id']
                item['source_quote_version'] = quote.get('version', 1)
                for version in [item, *(item.get('history') or [])]:
                    proof = version.get('field_sources', {}).get('rate_pct', {})
                    if proof.get('kind') == 'matched_quote':
                        proof['quote_id'] = quote['quote_id']
                        proof['quote_version'] = item['source_quote_version']
    return am_finalize(out, message)


def _resolve_modify(result, message, before, target):
    analysis = result.get('message_analysis') or {}
    qid = target['quote_id']
    if analysis.get('target_quote_id') == qid and analysis.get('intent') == 'MODIFY':
        return result
    # 引用已在原会话、原组中验证。沿用 Dify 的金额、利率和复核规则，仅修正目标选择。
    # 档位已在原报价组中核实，不能再将同一个序号按承接后的询价创建次序解析。
    selected = {**message, 'target_quote_id': qid}
    selected.pop('reply_to_message_id', None)
    selected.pop('reply_reference', None)
    ordinal_target = target['entity_id'] if target['entity_type'] == 'inquiry' else None
    eng_dict = globals() if 'apply_events' in globals() else vars(engine)
    out = am_special(selected, before, eng_dict, ordinal_target=ordinal_target)
    if not out or out.get('message_analysis', {}).get('target_quote_id') != qid:
        return _held(message, before, 'TARGET_NOT_FOUND')
    mid = message['message_id']
    state = out['state']
    engine._record_source(state, message)
    out['message_analysis']['reply_to_message_id'] = am_reference(message)[0]
    out['message_analysis']['target_resolution'] = 'source_ordinal' if not am_reference(message)[0] else 'quoted_message'
    cached = state.get('amendment_messages', {}).get(mid)
    if cached:
        cached['message_analysis'] = deepcopy(out['message_analysis'])
    return am_finalize(out, message)


def _bind_content(result, message, before, target):
    if target['entity_type'] != 'inquiry':
        return _held(message, before, 'TARGET_NOT_FOUND')
    iid = target['entity_id']
    if before.get('blocked_inquiries', {}).get(iid) or target.get('review_status') == 'needs_clarification':
        return _held(message, before, 'TARGET_INACTIVE')
    mid = message['message_id']
    # “7D成交”的期限是定位条件。去掉本轮误开的空草稿和已消解的多档歧义，
    # 不触碰原本的确认、修改和其他待复核项。
    if result.get('changes') or result.get('processing_status') == 'needs_clarification':
        other = [p for p in result.get('issues', []) if p.get('message_id') == mid
                 and p.get('code') not in ('TARGET_AMBIGUOUS', 'TARGET_NOT_FOUND', 'REFERENCE_TARGET_CONFLICT')]
        if other:
            return _held(message, before, 'TARGET_UNRESOLVED')
        result = am_finalize(engine.apply_events(message, before, [{'event_type': 'noop'}]), message)
    state = result['state']
    if state.get('last_message_id') != mid:
        return _held(message, before, 'TARGET_NOT_FOUND')
    entry = {
        'kind': 'deal_intent', 'message_id': mid, 'inquiry_id': iid,
        'proposer_id': message.get('sender_id'), 'proposer_direction': message.get('message_direction'),
    }
    state['last_content'] = entry
    prior = [p for p in before.get('ack_proposals') or [] if p.get('kind') != 'proposal']
    state['ack_proposals'] = [*prior, dict(entry)][-20:]
    state.setdefault('message_quote_links', {})[mid] = [target['quote_id']]
    analysis = result.setdefault('message_analysis', {})
    analysis.update(target_quote_id=target['quote_id'], target_inquiry_ids=[iid], target_resolution='anchored',
                    candidate_quote_ids=[target['quote_id']], reply_to_message_id=am_reference(message)[0])
    return result


def reconcile_money_target(message, before, result, *, force=False):
    """本地和远端工作流共用。核对多档选择、显式引用和历史报量归属，不改独立报价。"""
    if isinstance(result, dict) and result.get('targets_reconciled') and not force:
        return result
    if (not before or not before.get('business_quotes') or not isinstance(result, dict)
            or result.get('processing_status') in ('duplicate', 'security_blocked')
            or result.get('privacy_filtered') or result.get('message_id') != message.get('message_id')
            or message.get('content_type', 'text') != 'text' or message.get('source_text_complete') is False
            or not isinstance(result.get('state'), dict)
            or message.get('message_id') in (before.get('seen_message_ids') or [])
            or (before.get('last_message_time') and engine._instant(message) < engine._instant(
                {'message_time': before['last_message_time']}))):
        return result
    analysis = result.get('message_analysis') or {}
    if (analysis.get('observation_only') or analysis.get('collateral_only')
            or (result.get('independent_market') and result.get('quote_results'))):
        return result
    raw = cg_strip_broker(message.get('raw_text') or '')
    text = _action_clause(raw)
    ref = bool(message.get('reply_to_message_id') or message.get('reply_reference')
               or message.get('target_quote_id') or message.get('target_ordinal') is not None
               or message.get('reply_snapshot') is not None)
    if re.match(r'^\s*\[withdraw msg\]', raw, re.I):
        return result
    if _OFFER_WITHDRAW.search(raw):
        checked = (result['state'].get('sources', {}).get(message['message_id']) or {}).get('quote_withdrawal_checked')
        if not checked:
            withdrawn = withdraw_funding_offer(message, before)
            if withdrawn is not None:
                result = am_finalize(withdrawn, message)
                checked = True
        if checked:
            # am_finalize 登记本轮变更后，不让已撤档抢走在谈询价的焦点。
            state = result['state']
            active = before.get('active_business_quote_id')
            if 'active_offer_ids' in state:
                current = state['active_offer_ids']
                state['active_business_quote_id'] = current[0] if len(current) == 1 else None
            elif (state.get('business_quotes') or {}).get(active, {}).get('active'):
                state['active_business_quote_id'] = active
            else:
                state.pop('active_business_quote_id', None)
            return result
    if _unlinked_amount(message, before, result):
        return _held(message, before, 'UNLINKED_AMOUNT_SOURCE')
    eng_dict = globals() if 'apply_events' in globals() else vars(engine)
    issue = am_instruction_issue(message, before, eng_dict)
    if issue:
        return _held(message, before, issue)
    if (result.get('message_analysis') or {}).get('target_resolution') == 'explicit_all':
        return result
    if cg_nonassertive_instruction(raw):
        if result.get('changes') or result.get('amendment_results'):
            return am_finalize(engine.apply_events(message, before, [{'event_type': 'noop'}]), message)
        return result
    # 先检查完整应答指向。拆动作分句后，确认词可能已被当成装饰去除。
    ack = analysis.get('ack_resolution') or {}
    if ack.get('effect') in ('proposer_self_ack', 'target_held'):
        return result
    previous = before.get('last_content') or {}
    if (ack.get('inquiry_id') and ack.get('context_message_id') == previous.get('message_id')
            and ack.get('effect') in ('deal_confirmed', 'proposal_applied', 'modification_applied', 'already_applied')):
        if ref:
            target, failure = _target_select(message, before, text, modifying=False, taking=False)
            if failure or not target or target.get('entity_id') != ack['inquiry_id']:
                return _held(message, before, failure or 'REFERENCE_TARGET_CONFLICT')
            return result
        # 多笔在谈时仍可确认刚刚唯一定位的修改。单独的成交词继续走下方歧义检查。
        if ack['effect'] == 'deal_confirmed':
            if previous.get('kind') == 'modification':
                if (previous.get('quote_id') and ack.get('quote_id') == previous['quote_id']
                        and any(i.get('inquiry_id') == ack['inquiry_id'] and i.get('status') != 'cancelled'
                                and i.get('business_quote_id') == previous['quote_id'] for i in before.get('inquiries') or [])):
                    return result
            elif previous.get('kind') in ('proposal', 'deal_intent') and ack['inquiry_id'] == previous.get('inquiry_id'):
                return result
    if not text:
        return result
    if re.search(r'(?:撤销|作废|取消)\s*成交|成交\s*(?:撤销|作废|取消)', text) and (ref or _ORD.search(text)):
        target, failure = _target_select(message, before, text, modifying=False, taking=False)
        if failure or not target or target['entity_type'] != 'inquiry':
            return _held(message, before, failure or 'TARGET_NOT_FOUND')
        if result.get('processing_status') == 'needs_clarification':
            # 原报价引用覆盖多档，但档位和关联的活跃成交均唯一时，消解前置的整组歧义。
            issues = {i.get('code') for i in result.get('issues') or [] if i.get('message_id') == message['message_id']}
            deals = [d for d in before.get('deals') or [] if d.get('status') == 'confirmed'
                     and d.get('inquiry_id') == target['entity_id']]
            if issues != {'TARGET_AMBIGUOUS'} or len(deals) != 1 or result.get('changes'):
                return _held(message, before, 'TARGET_UNRESOLVED')
            result = am_finalize(engine.apply_events(message, before, [{'event_type': 'noop'}]), message)
        analysis = result.setdefault('message_analysis', {})
        analysis.update(target_inquiry_ids=[target['entity_id']], target_quote_id=target['quote_id'], target_resolution='anchored')
        result['state'].setdefault('message_quote_links', {})[message['message_id']] = [target['quote_id']]
        return result
    if _REFUSED.search(text):
        return result
    # 应答词加成交词（“可以，done”“OK，成交”）在多笔在谈且无唯一上文时同样留待核对，不静默放过。
    if (not ref and (re.fullmatch(r'(?:好[的滴嘞]?\s*)?(?:成交(?:了|哈|吧)?|done|已成交|敲定)[!！~～。\s]*', text, re.I)
                     or cg_is_ack_deal(text))
            and len([i for i in before.get('inquiries') or [] if i.get('status') != 'cancelled']) > 1):
        confirmed = cg_negotiated_focus(message, before)
        if (confirmed and before.get('business_date') == engine._date(message)
                and result.get('processing_status') == 'ok' and not result.get('changes')
                and not pending_amendment(confirmed, before)):
            iid, qid = confirmed['inquiry_id'], confirmed['business_quote_id']
            result.setdefault('message_analysis', {}).update(
                target_inquiry_ids=[iid], target_quote_id=qid, target_resolution='anchored')
            result['state'].setdefault('message_quote_links', {})[message['message_id']] = [qid]
            return result
        return _held(message, before, 'TARGET_AMBIGUOUS')
    if cg_is_ack(text):
        if not ref:
            return result
        target, failure = _target_select(message, before, text, modifying=False, taking=False)
        if failure or not target:
            return _held(message, before, failure or 'REFERENCE_UNRESOLVED')
        entry = before.get('last_content') or {}
        if ((entry.get('inquiry_id') and entry['inquiry_id'] != target['entity_id'])
                or (entry.get('quote_id') and entry['quote_id'] != target['quote_id'])):
            return _held(message, before, 'REFERENCE_TARGET_CONFLICT')
        return result
    intent = am_intent(message)
    modifying = intent == 'MODIFY'
    action = _TENOR.sub('', _ORD.sub('', text))
    action = re.sub(r'(?:那|这)(?:笔|档)|[\s，,：:]', '', action)
    if any(q.get('independent_offer') for q in before.get('quotes') or []):
        # 押品是承接条件，不属于“我要2亿”这个动作。原文仍交给同一档位资格校验。
        strip_pledge = globals().get('qc_pledge_action')
        if strip_pledge is None:
            from huaxia.quote_conditions import qc_pledge_action as strip_pledge
        action = strip_pledge(action)
    taking = not modifying and _taking_amount(action)
    if (ref and not taking and not intent and message.get('message_direction') == 'sent'
            and analysis.get('intent') == 'OTHER' and not result.get('changes')
            and not result.get('message_items') and not analysis.get('pending_proposal')
            and not re.search(r'[\n；;]|[验对兑]券|另起|成交|改|撤|提醒|通知', raw)
            and engine._direction_from_source(message, _target_dir_subject(raw, message, before)) and len(engine._source_tenors(raw)) <= 1):
        # 明确引用行情后带产品、方向或期限的回复也属于承接。先选中原档，再核验账户与量价。
        taking = bool(engine._amounts(raw) or engine._source_tenors(raw) or FB_ACCOUNT.match(raw))
    deal = not (modifying or taking) and cg_deal_intent(action)
    if not (modifying or deal or taking) or (not ref and not before.get('quotes') and not _ORD.search(text)):
        return result
    # 没有指定报价档位时，工作流已唯一定位的询价修改不能再与历史行情竞争。
    # 用修改前的询价独立核对目标和群聊发送人，保留工作流原有的生效或待复核结论。
    analysis = result.get('message_analysis') or {}
    if (modifying and not ref and analysis.get('intent') == 'MODIFY'
            and analysis.get('target_resolution') == 'unique_context'
            and not (_ORD.search(text) or _TENOR.search(_selector(text)) or re.search(r'报价|行情|档', text))):
        live = [i for i in before.get('inquiries') or [] if i.get('status') != 'cancelled']
        if (re.search(r'这笔|本笔|当前这笔', text)
                and before.get('active_business_quote_id') == analysis.get('target_quote_id')
                and any(i.get('business_quote_id') == analysis.get('target_quote_id') for i in live)):
            return result
        if (len(live) == 1 and live[0].get('business_quote_id')
                and live[0]['business_quote_id'] == analysis.get('target_quote_id')
                and inquiry_targets(message, before, {}) == {live[0]['inquiry_id']}):
            return result
    target, failure = _target_select(message, before, text, modifying=modifying, taking=taking)
    if failure:
        return _held(message, before, failure)
    if not target:
        return result
    if modifying:
        return _resolve_modify(result, message, before, target)
    if taking and target['entity_type'] == 'quote':
        return _take_quote(message, before, target) or result
    if deal:
        return _bind_content(result, message, before, target)
    return result
