"""多档资金报价的归属核验。沿用工作流的报价、修订和应答协议，不重发消息。"""
from __future__ import annotations

from copy import deepcopy
import re

from huaxia import context_engine as engine
from huaxia.context_amendments import am_finalize, am_intent, am_reference, am_special
from huaxia.context_guards import cg_deal_intent, cg_is_ack, cg_strip_broker

_ORD = re.compile(r'第\s*([1-9]\d{0,2}|[一二两三四五六七八九十]{1,3})\s*[笔档条]|前者|后者|前一[笔档]|后一[笔档]|最后一[笔档]')
_TENOR = re.compile(r'隔夜|O/N|(?<![A-Z])ON(?![A-Z])|[1-9]\d*\s*(?:个月|[DM天日月])', re.I)
_TAKE = re.compile(r'(?:我(?:方|们)?)?(?:要|来|借|拿|给我|收|接|融入|融出|出)\s*\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万|元)', re.I)
_REFUSED = re.compile(r'(?:不|别|取消|作废|撤回|没法|没要|未成交|待定|[?？]|吗|能否|如果|多少|再来|再借|再出|另开)')
_ACCOUNT = ('our_account_raw', 'counterparty_account_raw')
_PENDING = '引用或询价档位无法唯一确定，请核对'
_CONFLICT = '引用和消息中指定的询价档位不一致，请核对'


def source_quote_id(item):
    """按解析器的显式来源回溯报价。多档同一消息不能仅凭消息编号配对。"""
    if item.get('source_quote_id'):
        return item['source_quote_id']
    for version in (item, *reversed(item.get('history') or [])):
        proof = (version.get('field_sources') or {}).get('rate_pct') or {}
        if proof.get('kind') == 'matched_quote':
            return proof.get('quote_id')
    return None


def _ordinal(token, size):
    if token.isascii():
        return int(token)
    if token in ('前者', '前一笔', '前一档', '后者', '后一笔', '后一档'):
        return (1 if token.startswith('前') else 2) if size == 2 else 0
    if token.startswith('最后'):
        return size
    chars = '零一二三四五六七八九'
    token = token.replace('两', '二')
    if '十' in token:
        a, _, b = token.partition('十')
        if len(a) <= 1 and len(b) <= 1 and '十' not in b:
            return (chars.index(a) if a else 1) * 10 + (chars.index(b) if b else 0)
    return chars.index(token) if len(token) == 1 and token in chars else 0


def _action_clause(text):
    clauses = re.split('[，,；;。\n]', text)
    return ' '.join(s for s in clauses if not re.search(r'保持|不变|不改|别改|不要改|原价|沿用', s))


def _selector(text):
    # 更改后的期限、数量、价格不能反过来用于挑选被改的那一笔。
    return re.split(r'改|更正|调整|减至|降至|加到|变为|增加|减少|合计|总计', text, 1)[0]


def _reference_ids(message, before):
    ref, supplied, error = am_reference(message)
    if error:
        return [], error
    snapshot = message.get('reply_snapshot')
    if snapshot is not None:
        sid = snapshot.get('message_id') if isinstance(snapshot, dict) else None
        if not sid or (ref and sid != ref):
            return [], 'REFERENCE_ID_CONFLICT'
        ref, supplied = sid, True
    if not supplied:
        return None, ''
    source = (before.get('sources') or {}).get(ref)
    if not source or ref == message['message_id']:
        return [], 'REFERENCE_NOT_FOUND'
    if any(source.get(k) != message[k] for k in ('source_account_id', 'conversation_id')):
        return [], 'REFERENCE_SCOPE_MISMATCH'
    if engine._privacy_filtered(source) or source.get('source_text_complete') is False:
        return [], 'REFERENCE_UNRESOLVED'
    if engine._instant(source) > engine._instant(message):
        return [], 'REFERENCE_NOT_PRIOR'
    return (before.get('message_quote_links') or {}).get(ref, []), ''


def _select(message, before, text, *, modifying, taking):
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
    elif named:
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
            direction = engine._direction_from_source(message, 'sender')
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
    indexes = {_ordinal(m[1] or m[0], len(base)) for m in ordinals}
    if slot is not None:
        if type(slot) is not int:
            return None, 'TARGET_ID_INVALID'
        indexes.add(slot)
    if indexes:
        n = next(iter(indexes))
        if len(indexes) != 1 or not 1 <= n <= len(base):
            return None, 'TARGET_ORDINAL_INVALID'
        candidates = [base[n - 1]]
    if named:
        candidates = [k for k in candidates if k == named]
    if not candidates:
        return None, 'REFERENCE_TARGET_CONFLICT' if named else 'TARGET_NOT_FOUND'
    if len(tenors) > 1:
        return None, 'TARGET_AMBIGUOUS'
    names = {value for qid in candidates for field in _ACCOUNT
             if (value := (registry.get(qid, {}).get('fields') or {}).get(field)) and value in sources}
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
        if names and not any(fields.get(k) in names for k in _ACCOUNT):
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
    if len(selected) != 1:
        return None, 'TARGET_AMBIGUOUS' if selected else 'REFERENCE_TARGET_CONFLICT'
    record = selected[0]
    # 承接后，对后续议价、确认优先取该档唯一关联的询价。引用原报价改报仍指向原档。
    if record['entity_type'] == 'quote':
        qid = record['entity_id']
        children = links.get(qid, [])
        if children and not taking and (not modifying or ref_ids is None and not named):
            if len(children) != 1:
                return None, 'TARGET_AMBIGUOUS'
            record = registry.get(inquiries[children[0]].get('business_quote_id'))
            if not record or not record.get('active'):
                return None, 'TARGET_INACTIVE'
    return record, ''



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
    out['message_intents'] = []
    return out


def _take_quote(message, before, target):
    """按原工作流的事件归约器接量，只引用已选定且可用于该量的报价。"""
    quote = next((q for q in before['quotes'] if q['quote_id'] == target['entity_id']), None)
    if not quote or message['message_direction'] == quote.get('message_direction'):
        return None
    raw = message['raw_text']
    amounts = engine._amounts(raw)
    prices = engine._rates(raw)
    terms = quote.get('fields') or {}
    if (len(amounts) != 1 or len(prices) > 1 or not terms.get('tenor')
            or terms.get('funding_direction') not in ('借', '出')
            or quote.get('source_text_complete') is False or quote.get('review_status') == 'needs_clarification'
            or not engine._quote_amount_eligible(quote, amounts[0])):
        return _held(message, before, 'QUOTE_CONDITIONS_UNMET')
    explicit = engine._direction_from_source(message, 'sender')
    if explicit and explicit != terms['funding_direction']:
        return _held(message, before, 'REFERENCE_TARGET_CONFLICT')
    fields = {k: terms[k] for k in ('funding_direction', 'tenor')}
    evidence = {k: [quote['source_message_id']] for k in fields}
    if explicit:
        evidence['funding_direction'] = [message['message_id']]
    fields['amount_wan'] = amounts[0]
    evidence['amount_wan'] = [message['message_id']]
    if prices or terms.get('rate_pct') is not None:
        fields['rate_pct'] = prices[0] if prices else terms['rate_pct']
        evidence['rate_pct'] = [message['message_id'] if prices else quote['source_message_id']]
    event = {'event_type': 'open', 'fields': fields, 'field_sources': evidence}
    out = engine.apply_events(message, before, [event])
    if out.get('processing_status') != 'ok' or not out.get('changes'):
        return _held(message, before, 'TARGET_NOT_FOUND')
    iid = out['changes'][0]['inquiry_id']
    for entries in (out['state']['inquiries'], out.get('current_results', [])):
        for item in entries:
            if item.get('inquiry_id') == iid:
                item['source_quote_id'] = quote['quote_id']
                for version in [item, *(item.get('history') or [])]:
                    proof = version.get('field_sources', {}).get('rate_pct', {})
                    if proof.get('kind') == 'matched_quote':
                        proof['quote_id'] = quote['quote_id']
    return am_finalize(out, message)


def _resolve_modify(result, message, before, target):
    analysis = result.get('message_analysis') or {}
    qid = target['quote_id']
    if analysis.get('target_quote_id') == qid and analysis.get('intent') == 'MODIFY':
        return result
    # 引用已在原会话、原组中验证。沿用 Dify 的金额、利率和复核规则，仅修正目标选择。
    selected = {**message, 'target_quote_id': qid}
    selected.pop('reply_to_message_id', None)
    selected.pop('reply_reference', None)
    out = am_special(selected, before, vars(engine))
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
    entry = {'kind': 'deal_intent', 'message_id': mid, 'inquiry_id': iid}
    state['last_content'] = entry
    prior = [p for p in before.get('ack_proposals') or [] if p.get('kind') != 'proposal']
    state['ack_proposals'] = [*prior, dict(entry)][-20:]
    state.setdefault('message_quote_links', {})[mid] = [target['quote_id']]
    analysis = result.setdefault('message_analysis', {})
    analysis.update(target_quote_id=target['quote_id'], target_inquiry_ids=[iid], target_resolution='anchored',
                    candidate_quote_ids=[target['quote_id']], reply_to_message_id=am_reference(message)[0])
    return result


def reconcile_money_target(message, before, result):
    """本地和远端工作流共用。仅处理已应用文本中的多档选择和显式引用，不改独立报价。"""
    if (not before or not before.get('business_quotes') or not isinstance(result, dict)
            or result.get('processing_status') in ('duplicate', 'security_blocked')
            or result.get('privacy_filtered') or result.get('message_id') != message.get('message_id')
            or message.get('content_type', 'text') != 'text' or message.get('source_text_complete') is False
            or not isinstance(result.get('state'), dict)
            or message.get('message_id') in (before.get('seen_message_ids') or [])
            or (before.get('last_message_time') and engine._instant(message) < engine._instant(
                {'message_time': before['last_message_time']}))):
        return result
    text = _action_clause(cg_strip_broker(message.get('raw_text') or ''))
    ref = bool(message.get('reply_to_message_id') or message.get('reply_reference')
               or message.get('target_quote_id') or message.get('target_ordinal') is not None
               or message.get('reply_snapshot') is not None)
    if not text or _REFUSED.search(text) or re.match(r'^\s*\[withdraw msg\]', text, re.I):
        return result
    if cg_is_ack(text):
        if not ref:
            return result
        target, failure = _select(message, before, text, modifying=False, taking=False)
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
    taking = not modifying and bool(_TAKE.fullmatch(action))
    deal = not (modifying or taking) and cg_deal_intent(action)
    if not (modifying or deal or taking) or (not ref and not before.get('quotes')):
        return result
    target, failure = _select(message, before, text, modifying=modifying, taking=taking)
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
