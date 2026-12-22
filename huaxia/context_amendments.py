"""Stable business IDs and evidence-bound, review-required amendment proposals."""
import copy
import hashlib
import math
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation

if 'has_explicit_own_institution_evidence' not in globals():
    from huaxia.identity import (
        classify_institution_tier,
        extract_identity_profile,
        has_explicit_own_institution_evidence,
    )

if '_fb_dir_subject' not in globals():
    from huaxia.funding_blocks import _fb_dir_subject


def _am_dir_subject(raw, message, state=None):
    return _fb_dir_subject(raw, message, state)

AM_FIELDS = {'our_account_raw', 'counterparty_institution_raw', 'tenor', 'funding_direction', 'counterparty_trader_raw', 'amount_wan', 'rate_pct', 'collateral_conditions', 'our_trader_raw', 'counterparty_account_raw'}
AM_NUM = r'\d+(?:\.\d+)?'
AM_UNIT = r'kw|万元|亿元|万|亿|元|k|w|e'
AM_ASSIGN = r'(?:改成|改为|改到|调整为|调整到|变成|总共|总计|合计|减到|增至|改)'
AM_NUMERIC_ASSIGN = re.compile(AM_ASSIGN + r'\s*(?=\d|(?:[A-Za-z]\s*)?[+\-]\s*\d)')
AM_PLEDGE_TYPES = re.compile(
    r'(?:^|[，,；;。\s])\s*(?:只|仅)?(?:质押品|抵押品|押品|质押券|押券|压券|质押|押|压)'
    r'(?:类型|要求|类别)?\s*[:：]?\s*(?:只限|仅限|限制为|限定为|要求|只收|仅收|限|改为|改成|为|用)?\s*'
    r'((?:AAA|AA\+?)?\s*(?:国债|国开债|政金债|政策性金融债|金融债|利率债?|同业存单|存单|CD|信用债?|'
    r'地方政府债|地方债|商金债?|城投债|企业债|公司债|二级资本债|永续债|PPN))(?=\s*[。！!，,；;]?\s*$)', re.I)
AM_VALUE = re.compile(r'(?P<amount>' + AM_NUM + r'\s*(?:' + AM_UNIT + r')(?![A-Za-z0-9_]))|'
                      r'[1-9]\d*\s*(?:个月|[dDmM天日月])|' + AM_NUM + r'(?:\s*(?:%|bp))?', re.I)


def am_sync(state):
    registry=state.setdefault('business_quotes',{})
    links=state.setdefault('message_quote_links',{})
    for kind,items in [('quote',state.get('quotes',[])),('inquiry',state.get('inquiries',[]))]:
        for item in items:
            entity=item.get('quote_id') if kind=='quote' else item['inquiry_id']
            qid=item.get('business_quote_id') or (entity if kind=='quote' else 'qi-'+hashlib.sha256(entity.encode()).hexdigest()[:18])
            item['business_quote_id']=qid
            record=registry.setdefault(qid,{'quote_id':qid,'entity_type':kind,'entity_id':entity,'version':0,
                'fields':{},'review_status':'not_required','message_ids':[],
                'source_account_id':state['source_account_id'],'conversation_id':state['conversation_id'],
                'business_date':state['business_date'],'counterparty_sender_id':item.get('counterparty_sender_id') or (item.get('sender_id') if item.get('message_direction')=='received' else None)})
            if record['review_status']!='needs_clarification':
                record['fields']=copy.deepcopy(item['fields'])
                record['version']=max(record['version'],item.get('version',1),1)
            else:
                item['fields']=copy.deepcopy(record['fields'])
                if kind=='inquiry' and item.get('status')!='cancelled':item['status']='needs_clarification'
            record['active']=item.get('status') not in ('cancelled','withdrawn') and not item.get('superseded_by_quote_id')
            mids=[item.get('source_message_id'),item.get('created_message_id'),item.get('updated_message_id')]
            for mid in mids:
                if mid:
                    if mid not in record['message_ids']:record['message_ids'].append(mid)
                    values=links.setdefault(mid,[])
                    if qid not in values:values.append(qid)
    return registry


def am_link_inquiry_views(items, registry):
    """只为匹配既有登记的询价展示副本补编号和版本。没有变更时也能追到原报价。"""
    for item in items or []:
        qid, iid = item.get('business_quote_id'), item.get('inquiry_id')
        record = registry.get(qid) if qid and iid else None
        if (not record or record.get('entity_type') != 'inquiry' or record.get('entity_id') != iid
                or record.get('quote_id') != qid or not record.get('version')):
            continue
        if (item.get('quote_id') not in (None, qid)
                or item.get('quote_version') not in (None, record['version'])
                or item.get('version') not in (None, record['version'])):
            continue
        item['quote_id'] = qid
        item['quote_version'] = record['version']


def am_reference(message):
    ref=message.get('reply_reference',{})
    if ref is None:ref={}
    if not isinstance(ref,dict):return None,True,'REFERENCE_INVALID'
    if 'reply_to_message_id' in message and message['reply_to_message_id'] is not None and (not isinstance(message['reply_to_message_id'],str) or not message['reply_to_message_id'].strip()):return None,True,'REFERENCE_ID_INVALID'
    mid=message.get('reply_to_message_id') or ref.get('message_id')
    present=bool(mid or ref)
    if message.get('reply_to_message_id') and ref.get('message_id') and message['reply_to_message_id']!=ref['message_id']:return None,True,'REFERENCE_ID_CONFLICT'
    if present and ref.get('status') in ('unresolved','ambiguous','unsupported'):return None,True,'REFERENCE_UNRESOLVED'
    for field in ('source_account_id','conversation_id'):
        value=message.get('reference_'+field) or ref.get(field)
        if value and value!=message[field]:return None,True,'REFERENCE_SCOPE_MISMATCH'
    if mid is not None and (not isinstance(mid,str) or not mid.strip()):return None,True,'REFERENCE_ID_INVALID'
    return mid,present,None


def am_reference_links(message, state, ref):
    """待确认提议没有新业务编号。只允许应答直接引用最近提议所指的询价。"""
    ids = (state.get('message_quote_links') or {}).get(ref, [])
    previous = state.get('last_content') or {}
    if (ids or not ref or ref != previous.get('message_id')
            or previous.get('kind') not in ('proposal', 'deal_intent') or not previous.get('inquiry_id')):
        return ids
    raw = message.get('raw_text') or ''
    if not (_am_guard('cg_is_ack')(raw) or _am_guard('cg_is_ack_deal')(raw)):
        return ids
    return [qid for qid, r in (state.get('business_quotes') or {}).items()
            if r.get('entity_type') == 'inquiry' and r.get('entity_id') == previous['inquiry_id']]


def am_withdraw_quote(message, state, engine):
    """原发送方撤回某条报价时，按原消息定位整组，不从正文猜目标。"""
    ref, _, error = am_reference(message)
    other = message.get('withdrawn_message_id')
    origin = ref or other
    out = engine['apply_events'](message, state, [{'event_type': 'noop'}])
    if not origin or out.get('processing_status') != 'ok':
        return out
    quotes = [q for q in out['state'].get('quotes', []) if q.get('source_message_id') == origin]
    if not quotes:
        return out
    if (error or (other and other != origin) or any(
            q.get('sender_id') != message['sender_id'] or q.get('message_direction') != message['message_direction']
            for q in quotes)):
        out['processing_status'] = 'needs_clarification'
        out['message_analysis'] = {'intent': 'OTHER', 'observation_only': True,
                                   'fact_warning': '撤回来源与报价不一致，请核对'}
        return out
    out['message_analysis'] = {'intent': 'CANCEL', 'quote_withdrawal': True}
    for quote in quotes:
        if quote.get('status') in ('cancelled', 'withdrawn') or quote.get('superseded_by_quote_id'):
            continue
        quote.update(status='withdrawn', updated_message_id=message['message_id'],
                     version=quote.get('version', 1) + 1)
        out['quote_results'].append(copy.deepcopy(quote))
        out['changes'].append({'event_type': 'cancel', 'quote_id': quote['quote_id']})
    return out


def am_intent(message):
    original=_am_guard('cg_strip_broker')(message['raw_text']).strip()
    if re.match(r'^(?:麻烦|辛苦|帮我)?\s*(?:提醒|通知|转告|催)',original):return 'REMINDER'
    if '清空' in original and re.search(r'账户|帐户|产品|户名|户', original):
        return 'MODIFY'
    if re.search(r'不是单独发|原先.*笔.*的|并到.*笔|加在.*笔',original):return 'MODIFY'
    raw=am_action_text(original)
    # M2/P3: a market move broadcast ("7d涨1.52") and a number-less announcement ("我加量 稍等") are not amendments.
    if re.fullmatch(r'\s*(?:\d+\s*[dDmM天日]|隔夜)?\s*(?:涨|降|跌)(?:到|至)?\s*\d+(?:\.\d+)?\s*%?\s*',raw):return None
    if not re.search(r'\d',raw) and re.search(r'加量|减量|加点|减点',raw) and not re.search(r'改|更正|合计|总计',raw):return None
    if re.search(r'另(?:开|起|来)(?:一)?笔|新(?:开|增)(?:一)?笔|再(?:开|来|要)一笔|加(?:一笔|个单)|另一笔|新询价|新报价',raw):return 'NEW_INQUIRY'
    if re.match(r'^(?:麻烦|辛苦|帮我)?\s*(?:提醒|通知|转告|催)',raw):return 'REMINDER'
    conditions=am_condition_rules(raw)
    if conditions and re.search(r'出|借',raw) and not re.search(r'这笔|本笔|改|更正',raw):return None
    if conditions:return 'MODIFY'
    if re.search(r'不是单独发|原先.*笔.*的|并到.*笔|加在.*笔',raw):return 'MODIFY'
    if re.search(r'改|更正|调整|换券|换成|加(?!油|班)|减|多发|少发|上浮|下浮|上调|下调|涨|降|升到|升至|降至|总共|总计|合计',raw) or re.match(r'^\s*[+\-＋－]\s*\d',raw):return 'MODIFY'
    if (message.get('reply_to_message_id') or message.get('reply_reference')) and re.fullmatch(r'\d+\.\d+\s*%?|\d+\s*%',raw):return 'MODIFY'
    return None


def am_action_text(raw):
    value = _am_guard('cg_action_text')(raw)
    return re.sub('(?:换算成?|换成|折合|折算成?)\\s*(?:万元|亿元|元|千元)\\s*(?:就是|为|是|等于)', '单位说明', value)


def am_complete_numeric_change(text, e):
    """数字改值只接收完整的单一金额、利率、期限或清算表达式。"""
    for m in AM_NUMERIC_ASSIGN.finditer(text):
        value = e['SETTLEMENT_TERM'].match(text, m.end()) or AM_VALUE.match(text, m.end())
        if not value:
            return False
        if value.lastgroup == 'amount':
            # 带金额单位的值已有明确边界；二选一和范围仍不能取其中一个数。
            if re.match(r'\s*(?:(?:还是|或(?:者)?|到|至|[-~/])\s*\d|左右|上下|多|以上|以下|以内|起)', text[value.end():]):
                return False
        elif not e['VALUE_END'].match(text, value.end()):
            return False
    return True


def am_instruction_issue(message, state, e, *, ordinal_target=None):
    """核对原始引用、动作前的目标和时间单位，禁止把复合指令截成第一笔。"""
    raw = _am_guard('cg_strip_broker')(message.get('raw_text'))
    action = _am_guard('CG_INSTRUCTION')
    live = [i for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    if not (live or state.get('quotes')):
        return None
    clause_ordinals = _am_guard('cg_ordinals')
    if (not action.search(raw) and not re.search(r'验券|对券|兑券', raw)
            and not (len(live) > 1 and len(clause_ordinals(raw)) > 1)):
        return None
    if am_intent(message) == 'NEW_INQUIRY':
        return None
    normalized = am_action_text(e['_norm'](raw))
    if (any(not e['SETTLEMENT_TERM'].fullmatch(m[0]) for m in e['SETTLEMENT_SPAN'].finditer(normalized))
            or not am_complete_numeric_change(normalized, e)):
        return 'UNSUPPORTED_MONEY_TERM'
    clauses = _am_guard('cg_action_clauses')(raw)
    selector = _am_guard('cg_target_selector')
    ordinals = clause_ordinals(' '.join(clauses), len(live))
    if len(ordinals) > 1:
        return 'TARGET_AMBIGUOUS'
    if (len(clause_ordinals(raw, len(live))) > 1 and sum(bool(action.search(c)) for c in clauses) > 1
            and any(action.search(c) and not selector(c).strip() for c in clauses)):
        return 'TARGET_AMBIGUOUS'
    # 每个已点名的账户、期限分别限定范围，不能先取并集再只校验其中一项。
    selectors = []
    names = {i['fields'].get(key) for i in live for key in ('our_account_raw', 'counterparty_account_raw')}
    for clause in clauses:
        lead = selector(clause)
        for tenor in e['_source_tenors'](lead):
            selectors.append({i['inquiry_id'] for i in live if i['fields'].get('tenor') == tenor})
        for name in names:
            if name and (name in lead or re.search(re.escape(name) + r'(?:这笔|那笔)?(?:金额|本金|利率|价格|期限|清算)?(?:改|调整|更正)', clause)):
                selectors.append({i['inquiry_id'] for i in live
                                  if name in (i['fields'].get('our_account_raw'), i['fields'].get('counterparty_account_raw'))})
    ref, supplied, error = am_reference(message)
    if error:
        return error
    explicit = message.get('target_quote_id')
    linked = am_reference_links(message, state, ref) if supplied else []
    if supplied and explicit and explicit not in linked:
        return 'REFERENCE_TARGET_CONFLICT'
    bound = {i['inquiry_id'] for i in live if i.get('business_quote_id') in ([explicit] if explicit else linked)}
    if bound:
        selectors.append(bound)
    # 消息本身指定的档位按原报价顺序；只有未关联报价的笔序才按询价创建顺序。
    if ordinals and selectors and live:
        selectors.append({ordinal_target} if ordinal_target else
                         {i['inquiry_id'] for n, i in enumerate(live, 1) if n in ordinals})
    if live and len(selectors) > 1 and not set.intersection(*selectors):
        return 'REFERENCE_TARGET_CONFLICT' if bound else 'TARGET_AMBIGUOUS'
    return None


def am_target(message, state, e, *, use_focus=False, preferred_quote_id=None):
    registry = am_sync(state)
    ref, present, error = am_reference(message)
    if error:
        return (None, [], error)
    explicit = message.get('target_quote_id')
    if explicit is not None and (not isinstance(explicit, str) or not explicit.strip()):
        return (None, [], 'TARGET_ID_INVALID')
    explicit = explicit or preferred_quote_id
    if present:
        source = state.get('sources', {}).get(ref)
        if not source:
            return (None, [], 'REFERENCE_NOT_FOUND')
        if source.get('conversation_id') != message['conversation_id'] or source.get('source_account_id') != message['source_account_id']:
            return (None, [], 'REFERENCE_SCOPE_MISMATCH')
        if e['_privacy_filtered'](source):
            return (None, [], 'REFERENCE_PRIVATE_SOURCE')
        if e['_instant'](source) >= e['_instant'](message) and ref == message['message_id']:
            return (None, [], 'REFERENCE_NOT_PRIOR')
        if e['_instant'](source) > e['_instant'](message):
            return (None, [], 'REFERENCE_NOT_PRIOR')
        ids = am_reference_links(message, state, ref)
        if explicit and explicit not in ids:
            return (None, ids, 'REFERENCE_TARGET_CONFLICT')
        method = 'quoted_message'
    elif explicit:
        ids = [explicit] if explicit in registry else []
        method = 'explicit_quote_id'
    else:
        ids = [qid for qid, r in registry.items() if r.get('active')]
        inquiries = [qid for qid in ids if registry[qid]['entity_type'] == 'inquiry']
        if inquiries:
            ids = inquiries
        raw = ' '.join(_am_guard('cg_action_clauses')(message['raw_text']))
        selector = _am_guard('cg_target_selector')(raw)
        account_matches = [qid for qid in ids if any((registry[qid]['fields'].get(k) and registry[qid]['fields'][k] in selector for k in ('our_account_raw', 'counterparty_account_raw')))]
        if len(account_matches) > 1:
            # "青禾2号那笔加2000w，青禾5号那笔保持不变": a record named only in a keep clause is not the target.
            kept = [qid for qid in account_matches if any(registry[qid]['fields'].get(k) and re.search(re.escape(registry[qid]['fields'][k]) + '[^，,；;。\\n]{0,8}(?:保持|不变|原价|沿用)', raw) for k in ('our_account_raw', 'counterparty_account_raw'))]
            rest = [qid for qid in account_matches if qid not in kept]
            if kept and rest:
                account_matches = rest
        if account_matches:
            ids = account_matches
        tenors = e['_source_tenors'](raw)
        if len(tenors) == 1 and (not re.search('(?:期限|天数).*(?:改|更正)|(?:改|更正)(?:成|为|到)?\\s*(?:隔夜|\\d+\\s*[dDmM天日])', raw)):
            ids = [qid for qid in ids if registry[qid]['fields'].get('tenor') in tenors]
        if use_focus and re.search('这笔|本笔|当前这笔', raw) and (state.get('active_business_quote_id') in ids):
            ids = [state['active_business_quote_id']]
        if len(ids) > 1:
            # "只改第一笔，第二笔保持": an ordinal named in a modifying clause (not a keep clause) picks the record.
            ordinal_ids = am_ordinal_targets(raw, state, ids)
            if len(ordinal_ids) == 1:
                ids = ordinal_ids
        method = 'unique_context'
    ids = list(dict.fromkeys(ids))
    if len(ids) != 1:
        return (None, ids, 'TARGET_NOT_FOUND' if not ids else 'TARGET_AMBIGUOUS')
    record = registry.get(ids[0])
    if not record or not record.get('active'):
        return (None, ids, 'TARGET_INACTIVE')
    if any((record.get(k) != state.get(k) for k in ('source_account_id', 'conversation_id'))):
        return (None, ids, 'REFERENCE_SCOPE_MISMATCH')
    if message.get('conversation_type') == 'group' and message['message_direction'] == 'received' and (record.get('counterparty_sender_id') != message['sender_id']):
        return (None, ids, 'REFERENCE_PARTICIPANT_MISMATCH')
    return (record, ids, method)


def am_ordinal_targets(raw, state, ids):
    """Business quote ids named by ordinal ("第一笔") in modifying clauses; keep clauses ("第二笔保持") do not count."""
    registry = state.get('business_quotes', {})
    order = [i['inquiry_id'] for i in state.get('inquiries', []) if i.get('status') != 'cancelled']
    selected = {order[n - 1] for n in _am_guard('cg_ordinals')(raw, len(order)) if 1 <= n <= len(order)}
    return [q for q in ids if (registry.get(q) or {}).get('entity_id') in selected]


def am_amount(number,unit,e):
    return float(Decimal(number)*e['UNITS'][unit.lower() if unit else 'w'])


def am_condition_rules(raw):
    handler=globals().get('qc_rules')
    if handler is None:
        from huaxia.quote_conditions import qc_rules as handler
    return handler(raw)[0]


def am_operations(message, e):
    raw = am_action_text(e['_norm'](message['raw_text']))
    if not am_complete_numeric_change(raw, e):
        return []
    # 清算的加号和期限数字都不能参与金额运算。
    ops = []
    for match in e['SETTLEMENT_TERM'].finditer(raw):
        # 与整组清算同口径：“明天+0”是次日基准、T+0，原文和基准日一并保留。
        for field, value in am_settlement_values(match[0], message, e).items():
            ops.append({'field': field, 'operation': 'set', 'value': value, 'unit': '清算', 'source_text': match[0]})
    for span in (e['SETTLEMENT_SPAN'], e['UNSUPPORTED_TENOR']):
        raw = span.sub(lambda m: ' ' * len(m[0]), raw)
    rate_raw = re.sub('[^，,；;\\n。]*(?:折扣|折算|换券)[^，,；;\\n。]*', lambda match: ' ' * len(match[0]), raw)
    conditions = am_condition_rules(raw)
    if conditions:
        return [{'field': 'pricing_conditions', 'operation': 'conditions', 'value': conditions, 'unit': '条件价', 'source_text': raw.strip()}]
    for m in re.finditer('([+\\-]|增加|减少|上浮|下浮|上调|下调|加|减|降|涨)\\s*(' + AM_NUM + ')\\s*bp(?![A-Za-z0-9_])', raw, re.I):
        sign = -1 if m[1] in ('-', '减少', '下浮', '下调', '减', '降') else 1
        ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * sign / 100), 'unit': '百分点', 'source_text': m[0]})
    for m in re.finditer('((?<![A-Za-z0-9.])[+\\-]|增加|减少|多发|少发|加|减)\\s*(' + AM_NUM + ')\\s*(' + AM_UNIT + ')?(?![A-Za-z0-9_.%])', raw, re.I):
        if re.search('折扣|折算|利率|价格', raw[max(0, m.start() - 5):m.start()]):
            continue
        if not m[3] and not e['VALUE_END'].match(raw, m.end(2)):
            continue
        if not m[3] and '.' in m[2] and (not re.search('金额|量|本金', raw[:m.start()])):
            continue
        sign = -1 if m[1] in ('-', '减少', '少发', '减') else 1
        ops.append({'field': 'amount_wan', 'operation': 'delta', 'delta': am_amount(m[2], m[3], e) * sign, 'unit': '万元', 'source_text': m[0]})
    for m in re.finditer('(?:金额|本金|总量|量)?\\s*' + AM_ASSIGN + '\\s*(' + AM_NUM + ')\\s*(' + AM_UNIT + ')?(?![A-Za-z0-9_.%])', raw, re.I):
        if re.search('利率|报价|价格|折扣|折算|期限', raw[max(0, m.start() - 5):m.start()]):
            continue
        if not m[2] and not e['VALUE_END'].match(raw, m.end(1)):
            continue
        if not m[2] and '.' in m[1] and (not re.search('金额|本金|总量|量', m[0])):
            continue
        ops.append({'field': 'amount_wan', 'operation': 'set', 'value': am_amount(m[1], m[2], e), 'unit': '万元', 'source_text': m[0]})
    if rate_raw.strip():
        rate_tail_guard = '(?!(?:[A-Za-z0-9_.%]|\\s*(?:(?:bp|kw|k|w|e)(?![A-Za-z0-9_])|亿元|万元|亿|万|元|千元|千|本金|金额|号|期|类|年|天|日|个月|折|个|只|笔)))'
        for m in re.finditer('(?:(利率|报价|价格|价)\\s*)?(?:改成|改为|改到|更正为|更正成|调整到|调整为|调到|调至|降到|降至|升到|升至|涨到|涨至|改(?:利率|价格)[成为到至]|改价|改)\\s*(' + AM_NUM + ')\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            if m[1] or m[3] or '.' in m[2]:
                ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(m[2]), 'unit': '%', 'source_text': m[0]})
        if not ops and re.fullmatch('\\d+\\.\\d+\\s*%?|\\d+\\s*%', rate_raw):
            ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(rate_raw.rstrip('%').strip()), 'unit': '%', 'source_text': rate_raw})
        for m in re.finditer('(?:利率|价格|价)?\\s*([+\\-])\\s*(\\d+\\.\\d+)\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * (-1 if m[1] == '-' else 1)), 'unit': '百分点', 'source_text': m[0]})
        for m in re.finditer('(?:利率|价格|价)\\s*(上调|下调|上浮|下浮|涨|降)(?!(?:到|至))\\s*(' + AM_NUM + ')\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * (-1 if m[1] in ('下调', '下浮', '降') else 1)), 'unit': '百分点', 'source_text': m[0]})
    m = re.search(r'(?:期限|天数)?\s*(?:改成|改为|改到|更正为|更正成|改)\s*(隔夜|[1-9]\d*\s*(?:[dDmM天日]|个月|月(?!\s*\d)))', raw)
    if m:
        ops.append({'field': 'tenor', 'operation': 'set', 'value': e['_tenor'](m[1]), 'unit': None, 'source_text': m[0]})
    if re.search('换券|(?:押券|抵押券|折扣|折算).*?(?:改|换|加|减)|(?:改|换)(?:成|为|一下|押|用)?\\s*(?:国债|存单|信用债|利率债)', raw):
        value = {'change_raw': raw, 'verification_status': 'not_executed'}
        dm = re.search('折(?:扣|算).*?(?:改为|改成|改|调到)\\s*(' + AM_NUM + ')\\s*(%|折)?', raw)
        if dm:
            ratio = Decimal(dm[1])
            ratio = ratio / 100 if dm[2] == '%' or ratio > 10 else ratio / 10 if ratio > 1 else ratio
            value['discount_ratio'] = float(ratio)
            code = re.search('(?<!\\d)(\\d{6,12})(?:\\.[A-Za-z]{2})?(?!\\d)', raw)
            value['bond_code'] = code[1] if code else None
        ops.append({'field': 'collateral_conditions', 'operation': 'set', 'value': value, 'unit': None, 'source_text': raw})
    if (any(op['field'] == 'amount_wan' for op in ops)
            and not any(op['field'] == 'rate_pct' for op in ops)):
        # 并列字段共享修改动词。只接受完整的独立利率值，不能取条件、区间或折扣中的数。
        stated = re.search(r'(?:^|[，,；;\s])\s*(?:利率|年化利率)\s*[:：]?\s*(' + AM_NUM
                           + r')\s*(%)?\s*[。！!]*$', rate_raw)
        if stated and (stated[2] or '.' in stated[1]) and len(e['_rates'](rate_raw)) == 1:
            ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(stated[1]),
                        'unit': '%', 'source_text': stated[0]})
    # 同一条定向改量中的押品限制是该笔条件，不能创建对券、验券或折扣结论。
    if any(op['field'] == 'amount_wan' for op in ops) and not any(op['field'] == 'collateral_conditions' for op in ops):
        pledge = AM_PLEDGE_TYPES.search(raw)
        if pledge:
            ops.append({'field': 'collateral_types', 'operation': 'set', 'value': [pledge[1].strip()],
                        'unit': '押品类型', 'source_text': pledge[0].strip()})
    return ops


def am_apply_candidate(state,record,fields,message):
    previous_fields=copy.deepcopy(record['fields'])
    direction=fields.get('funding_direction')
    fields['huaxia_repo_direction']='正回购' if direction=='借' else '逆回购' if direction=='出' else None
    if record['review_status']!='needs_clarification':record['baseline_fields']=copy.deepcopy(record['fields'])
    record['fields']=copy.deepcopy(fields);record['version']+=1;record['review_status']='needs_clarification'
    record['updated_message_id']=message['message_id']
    items=state['inquiries'] if record['entity_type']=='inquiry' else state['quotes']
    for item in items:
        ident=item.get('inquiry_id') if record['entity_type']=='inquiry' else item.get('quote_id')
        if ident!=record['entity_id']:continue
        item['fields']=copy.deepcopy(fields);item['updated_message_id']=message['message_id']
        item['review_status']='needs_clarification';item['business_quote_id']=record['quote_id']
        for key,value in fields.items():
            if previous_fields.get(key)!=value:
                item.setdefault('field_sources',{})[key]={'message_ids':[message['message_id']],'kind':'review_required_candidate','evidence_complete':message.get('source_text_complete',True)}
        if record['entity_type']=='inquiry':
            item['status']='needs_clarification'
            item['issues']=list(dict.fromkeys(item.get('issues',[])+['AMENDMENT_REVIEW_REQUIRED']))
            state.setdefault('blocked_inquiries',{})[ident]=message['message_id']
        else:item['condition_evaluation_required']=True


_AM_ACCOUNT_NOUN = r'(?:产品(?:账户|帐户|名称|户|名)?|账户|帐户|户名|户)'
_AM_LOCAL_PARTIES = ('本方', '我方', '我司', '我们', '我')
_AM_ACCOUNT_PARTIES = ('本方', '对方', '对手方', '对手', '我方', '我司', '我们', '我', '你方', '你们', '你',
                       '贵方', '贵司', '贵行', '借入方', '融资方', '出资方', '出借方')
_AM_RECEIVER_ACCOUNT = re.compile(
    r'(?:对方|对手方?|你方|你们?|贵方|贵司|贵行)(?:的)?\s*(?:专户|' + _AM_ACCOUNT_NOUN + r')')
_AM_PAIR_VALUE = r'(?:\s*(?:更正为|改为|改成|换成|换为|改用|应为|为|是|用))?(?:\s*[:：])?\s*([^\s，,；;。\n]{2,60})'
_AM_SENDER_PAIR = re.compile(r'本方(?:的)?\s*(?:专户|' + _AM_ACCOUNT_NOUN + r')' + _AM_PAIR_VALUE)
_AM_RECEIVER_PAIR = re.compile(_AM_RECEIVER_ACCOUNT.pattern + _AM_PAIR_VALUE)


def am_explicitly_external(name, profile):
    """Tier 0 且带同业理财、外部机构关键词或近邻名的户名。无品牌的裸产品名不算。"""
    text = str(name or '').strip()
    if not text or classify_institution_tier(text, profile):
        return False
    lookalike = globals().get('is_external_lookalike')
    if lookalike is None:
        from huaxia.identity import is_external_lookalike as lookalike
    return bool(lookalike(text, profile) or any(
        tok and tok in text for group in ('peer_wealth_managers', 'external_institution_keywords')
        for tok in (profile.get(group) or ())))


def am_paired_relay(message, profile=None):
    """收件成对列出本方户和对方户时默认按发言人视角。仅当对方户值是明确外部机构、本方户值有本方证据时，
    才是中介或对手转发本方要素单（外部机构不能成为本方户）。fast_terms 与主数据候选共用此口径。"""
    if message.get('message_direction') != 'received':
        return False
    raw = str(message.get('raw_text') or '')
    own, other = _AM_SENDER_PAIR.search(raw), _AM_RECEIVER_PAIR.search(raw)
    if not own or not other:
        return False
    profile = profile or extract_identity_profile(message)
    value = own.group(own.lastindex)
    return bool((has_explicit_own_institution_evidence(value, profile) or classify_institution_tier(value, profile) >= 1)
                and am_explicitly_external(other.group(other.lastindex), profile))


def am_account_label_pattern(profile=None):
    """收发角色和维护的机构名使用同一个账户标签边界。"""
    profile = profile or extract_identity_profile()
    names = set(_AM_ACCOUNT_PARTIES)
    names.update(name for name in (profile.get('org_aliases') or ()) if isinstance(name, str) and name)
    return re.compile('(' + '|'.join(re.escape(k) for k in sorted(names, key=lambda x: (-len(x), x)))
                      + r')(?:的)?\s*(?:专户|' + _AM_ACCOUNT_NOUN + ')')


def am_labeled_account_field(role, message, record=None, value=None):
    """我方、对方以当前发言人为基准。明示机构或借贷方时使用其固定归属。"""
    if role in ('借入方', '融资方', '出资方', '出借方'):
        direction = ((record or {}).get('fields') or {}).get('funding_direction')
        if direction not in ('借', '出'):
            return None
        local = (direction == '借') == (role in ('借入方', '融资方'))
    elif role in _AM_ACCOUNT_PARTIES:
        if message.get('message_direction') not in ('sent', 'received'):
            return None
        local = (message['message_direction'] == 'sent') == (role in _AM_LOCAL_PARTIES)
        if message['message_direction'] == 'received' and role in ('本方', '对方', '对手方', '对手', '你方', '你们', '你',
                                                               '贵方', '贵司', '贵行') and am_paired_relay(message):
            # 转发本方要素单：本方标签就是本方，另一侧是外部对手。
            local = role == '本方'
        elif (not local and role == '本方' and value
                and not _AM_RECEIVER_ACCOUNT.search(message.get('raw_text') or '')):
            # 收到双侧标签时，收件方已有独立户名，不能再按品牌把发件方的户名翻到本方。
            # 只转发单侧“本方户”时，才用该标签内的本方产品证据识别转发模板。
            product = re.sub(r'^\s*(?:更正为|改为|改成|换成|换为|改用|应为|为|是|用)?\s*[:：]?\s*', '', str(value))
            profile = extract_identity_profile(message)
            local = (has_explicit_own_institution_evidence(product, profile)
                     or classify_institution_tier(product, profile) >= 1)
    elif role in (extract_identity_profile(message).get('org_aliases') or ()):
        local = True
    else:
        return None
    return 'our_account_raw' if local else 'counterparty_account_raw'


def am_account_role_supported(field, value, message, record):
    if field not in ('our_account_raw', 'counterparty_account_raw'):
        return True
    profile = extract_identity_profile(message)
    text = message['raw_text']
    roles = set()
    labels = am_account_label_pattern(profile)
    for clause in re.split(r'[，,；;。\n]', text):
        if str(value) not in clause:
            continue
        prefix = clause[:clause.find(str(value))]
        if re.search(r'(?:双方|两边)(?:的)?\s*' + _AM_ACCOUNT_NOUN, prefix):
            return False
        matched = False
        # 只有紧邻在值前的标签管辖该值。同一分句中前一组“本方户：A”不能串到后一组“贵司户：B”。
        for match in list(labels.finditer(prefix))[-1:]:
            matched = True
            slot = am_labeled_account_field(match[1], message, record, value)
            if not slot:
                return False
            roles.add(slot)
        if not matched:
            acct_mention = re.search(r'([^\s，,；;。\n]{2,32}?)(?:的)?\s*' + _AM_ACCOUNT_NOUN, prefix)
            if acct_mention and has_explicit_own_institution_evidence(acct_mention[1], profile):
                roles.add('our_account_raw')
    if roles:
        return roles == {field}
    bound = [k for k in ('our_account_raw', 'counterparty_account_raw') if record['fields'].get(k)]
    mentioned = [k for k in bound if record['fields'][k] in text]
    return (mentioned if mentioned else bound) == [field]


def am_explicit_reference(record, message, state):
    """True when the current message names the record by account or ordinal ("第一笔")."""
    raw = message.get('raw_text') or ''
    fields = record.get('fields') or {}
    if any(isinstance(fields.get(k), str) and fields.get(k) and fields[k] in raw for k in ('our_account_raw', 'counterparty_account_raw')):
        return True
    ids = [i.get('inquiry_id') for i in (state or {}).get('inquiries', [])]
    if record.get('entity_id') in ids:
        ordinal = ids.index(record['entity_id']) + 1
        word = {1: '一', 2: '二', 3: '三', 4: '四', 5: '五', 6: '六', 7: '七', 8: '八', 9: '九'}.get(ordinal, str(ordinal))
        return bool(re.search('第(?:' + str(ordinal) + '|' + word + ')笔', raw))
    return False


def am_keep_event(event, state):
    """An event for another record that only repeats that record's current values ("第二笔保持原价")."""
    fields = event.get('fields') if isinstance(event.get('fields'), dict) else None
    if fields is None or not state:
        return False
    target = event.get('target_id')
    other = next((i for i in state.get('inquiries', []) if target in (i.get('inquiry_id'), i.get('business_quote_id'))), None)
    return bool(other) and all((other.get('fields') or {}).get(k) == v for k, v in fields.items())


def am_model_operations(events, record, message, e, existing, state=None):
    if not isinstance(events, list) or len(events) > 40:
        return ([], ['MODEL_EVENTS_INVALID'])
    operations, errors, seen = ([], [], set())
    active_message = dict(message, raw_text=am_action_text(message["raw_text"]))
    ruled = {op['field'] for op in existing}
    explicit_ref = am_explicit_reference(record, message, state)
    for event in events:
        if not isinstance(event, dict):
            errors.append('MODEL_EVENT_INVALID')
            continue
        if event.get('event_type') in ('noop', 'ack', 'question', 'collateral'):
            continue
        if event.get('event_type') not in ('update', 'open', 'quote') or event.get('target_id') not in (None, record['quote_id'], record['entity_id']):
            # M2/P6: "另一笔保持原价" is not a conflicting amendment target.
            if event.get('event_type') == 'update' and am_keep_event(event, state):
                continue
            errors.append('MODEL_AMENDMENT_TARGET_CONFLICT')
            continue
        fields = event.get('fields', {})
        if not isinstance(fields, dict):
            errors.append('MODEL_FIELDS_INVALID')
            continue
        for key, value in fields.items():
            if key in ('our_account_raw', 'counterparty_account_raw') and value is not None:
                roles = [field for field in ('our_account_raw', 'counterparty_account_raw')
                         if am_account_role_supported(field, value, active_message, record)]
                if len(roles) != 1:
                    errors.append('MODEL_AMENDMENT_ROLE_UNRESOLVED')
                    continue
                # The raw message and communication direction determine the slot,
                # not the model's guessed account-field name.
                key = roles[0]
            if key in ruled or value is None or value == record['fields'].get(key):
                continue
            if key not in AM_FIELDS or key == 'collateral_conditions':
                errors.append('MODEL_AMENDMENT_FIELD_INVALID')
                continue
            if not am_account_role_supported(key, value, active_message, record):
                errors.append('MODEL_AMENDMENT_ROLE_UNRESOLVED')
                continue
            evidence = [active_message]
            # M2/P6: an explicit reference to the record may confirm a value proposed in an earlier message.
            if explicit_ref and state and key in ('amount_wan', 'rate_pct', 'tenor'):
                cited = (event.get('field_sources') or {}).get(key) or []
                evidence += [state['sources'][mid] for mid in cited if isinstance(mid, str) and mid != message['message_id'] and mid in state.get('sources', {})]
            try:
                value = e['_check_field'](key, value, evidence, {}, {'fields': record['fields']}, event)
            except (ValueError, TypeError, KeyError):
                errors.append('MODEL_AMENDMENT_EVIDENCE_INVALID')
                continue
            if key in seen:
                previous = [op for op in operations if op['field'] == key]
                if len(previous) == 1 and previous[0]['value'] == value:
                    continue
                # Conflicting values invalidate this field, including its first
                # proposal. Unrelated well-grounded fields remain eligible.
                operations[:] = [op for op in operations if op['field'] != key]
                errors.append('MODEL_AMENDMENT_FIELD_CONFLICT')
                continue
            seen.add(key)
            operations.append({'field': key, 'operation': 'set', 'value': value, 'unit': '万元' if key == 'amount_wan' else '%' if key == 'rate_pct' else '字段值', 'source_text': message['raw_text']})
    return (operations, errors)


def am_new_inquiry_accounts(message, direction, *, is_local=None):
    """M2/P4: accounts named in a complete "另起一笔" sentence ("X借隔夜…，发Y")."""
    raw = message['raw_text']
    name = r'([^\s，,：:；;。、]{2,30}?(?:号|户|计划|专户|产品))'
    fields = {}
    local_flag = (message['message_direction'] == 'sent') if is_local is None else bool(is_local)
    sender = re.search(r'(?:^|[\s，,：:；;。])' + name + r'\s*(?:借|出|融入|融出|正回购|逆回购)', raw)
    if sender:
        fields['our_account_raw' if local_flag else 'counterparty_account_raw'] = sender[1]
    lender = re.search(r'发(?:到|给)?\s*' + name, raw)
    if lender and direction in ('借', '出'):
        slot = 'counterparty_account_raw' if direction == '借' else 'our_account_raw'
        if fields.get(slot) in (None, lender[1]):
            fields[slot] = lender[1]
    return fields


AM_DIRECT_RESOLUTIONS = ('unique_context', 'explicit_quote_id', 'quoted_message')
AM_DIRECT_FIELDS = ('amount_wan', 'rate_pct', 'tenor', 'settlement_speed', 'settlement_raw', 'settlement_base_date',
                    'collateral_types')
# M4 (用户裁决 2026-12-11): an explicit account correction with a unique target applies directly.
AM_ACCOUNT_DIRECT_FIELDS = ('our_account_raw', 'counterparty_account_raw')
AM_ACCOUNT_CORRECTION = re.compile(r'更正|改为|改成|换成|换为|改用|应为|写错|以.{0,16}为准')


def am_explicit_account_op(op, message):
    """An account value written verbatim in an explicit correction ("更正本方户为XX")."""
    raw = str(message.get('raw_text') or '')
    value = op.get('new_value', op.get('value'))
    if op.get('operation') == 'clear':
        return op.get('field') in AM_ACCOUNT_DIRECT_FIELDS and value is None and '清空' in raw
    return bool(
        op.get('field') in AM_ACCOUNT_DIRECT_FIELDS and op.get('operation') == 'set'
        and isinstance(value, str) and value.strip() and value in raw
        and value != op.get('old_value') and AM_ACCOUNT_CORRECTION.search(raw)
    )


def am_account_assignments(message, record, state):
    """两个明确主体可在同一轮各改一次，按旧快照同时核对。"""
    raw = _am_guard('cg_strip_broker')(message['raw_text']).strip()
    labels = am_account_label_pattern(extract_identity_profile(message, state))
    if message.get('source_text_complete') is False or _am_guard('CG_NONASSERTIVE').search(raw):
        return []
    ops = {}
    for clause in re.split(r'[，,；;。\n]', raw):
        clause = clause.strip(' \t!！')
        if not clause or re.fullmatch(r'(?:其[他它余]|剩余|别的)(?:的|都|要素|信息)?(?:不变|保持不变|照旧|同上|按原来|按之前|和之前一样)'
                                      r'|谢谢|不好意思|抱歉|(?:之前|刚才|刚刚)?(?:写|填|发|说)错了?', clause):
            continue
        # “其余沿用原先的”只限定修改范围，不能带入新要素或第二个动作。
        if (ops and re.fullmatch(r'(?:其[他它余]|剩余|别的)[\u4e00-\u9fff]{1,12}', clause)
                and re.search(r'旧|原|之前|照|相同|前|保持|维持|仍|一样|沿用|统一', clause)
                and not re.search(r'成交|撤|改|换|取消|户|量|额|利率|清算|结算|价|借|出|押|券|降|提|增|加|减|期|发|给|否|不|没|别', clause)
                and not _am_guard('CG_ANY_INSTRUCTION').search(clause)):
            continue
        prefix = re.match(r'^(?:(?:这笔|那笔|本笔|上笔|上一笔|之前|刚才|刚刚|刚|同时|另外|更正|修改|纠正|一下|下|把|的)\s*){0,6}', clause)
        correction = re.search('更正|修改|纠正', prefix[0])
        part = clause[prefix.end():]
        clear_first = part.startswith('清空')
        if clear_first:
            part = part[2:].lstrip()
        label = labels.match(part)
        if not label:
            return []
        tail = part[label.end():].strip()
        if (clear_first and not tail) or tail == '清空':
            value, operation = None, 'clear'
        else:
            verb = r'(?:为|是|用|改为|改成|换成|换为|改用|应为)' if correction else r'(?:更正为|改为|改成|换成|换为|改用|应为)'
            match = re.fullmatch(verb + r'\s*[:：]?\s*([\w（）()—－-]{2,60})', tail)
            if clear_first or not match or not _am_guard('cg_account_shape_ok')(match[1], state):
                return []
            value, operation = match[1], 'set'
        field = am_labeled_account_field(label[1], message, record, value)
        if not field or field in ops:
            return []
        ops[field] = {'field': field, 'operation': operation, 'value': value,
                      'unit': '字段值', 'source_text': clause}
    names = [ops[k]['value'] if k in ops else record['fields'].get(k) for k in AM_ACCOUNT_DIRECT_FIELDS]
    if names[0] and names[0] == names[1]:
        return []
    return list(ops.values())


def am_direct_apply(state, record, computed, message, e, *, proposal_id=None):
    """M4: an explicit numeric amendment with a unique target updates the inquiry without review."""
    inquiry = next((i for i in state['inquiries'] if i['inquiry_id'] == record['entity_id']), None)
    if inquiry is None:
        return []
    before = copy.deepcopy(inquiry)
    changed = {}
    complete = message.get('source_text_complete', True) is not False
    for op in computed:
        field, new = op['field'], op['new_value']
        old = inquiry['fields'].get(field)
        # 同值明示重报把继承价变成本轮明确报价，改量时仍以这次来源为准。
        stated_rate = (field == 'rate_pct' and complete and op.get('operation') == 'set'
                       and (before.get('field_sources', {}).get(field) or {}).get('kind') == 'matched_quote'
                       and new in e['_rates'](message['raw_text']))
        if old == new and not stated_rate:
            continue
        inquiry['fields'][field] = new
        inquiry.setdefault('field_sources', {})[field] = {
            'message_ids': [proposal_id, message['message_id']] if proposal_id else [message['message_id']],
            'kind': 'ack_confirmed_proposal' if proposal_id else 'explicit_amendment', 'evidence_complete': complete}
        if op.get('operation') == 'clear':
            inquiry['field_sources'].pop(field, None)
        changed[field] = {'old': old, 'new': new}
    # 直接改量也要核对原行情起量。原条件仍有效时不主动切换到其他报价。
    proof = before.get('field_sources', {}).get('rate_pct', {})
    awaiting_amount = (before['fields'].get('rate_pct') is None
                       and (before.get('inherited_price_invalid') or
                            (before.get('source_quote_id') and 'QUOTE_CONDITIONS_UNMET' in before.get('issues', []))))
    inherited = (proof.get('kind') == 'matched_quote' or awaiting_amount) and 'rate_pct' not in changed
    reprice = 'tenor' in changed
    if inherited and 'amount_wan' in changed:
        source = next((q for q in state.get('quotes', []) if q.get('quote_id') == proof.get('quote_id')), None)
        reprice = reprice or not source or not e['_quote_price_eligible'](source, inquiry, state)
    if inherited and reprice:
        changed['rate_pct'] = {'old': inquiry['fields'].get('rate_pct'), 'new': None}
        inquiry['fields']['rate_pct'] = None
        inquiry['field_sources'].pop('rate_pct', None)
        e['_quote_inheritance'](state, inquiry, message)
        changed['rate_pct']['new'] = inquiry['fields'].get('rate_pct')
        if awaiting_amount and changed['rate_pct']['new'] is None:
            changed.pop('rate_pct')
    e['_mark_quote_validity'](inquiry, before)
    direction = inquiry['fields'].get('funding_direction')
    inquiry['fields']['huaxia_repo_direction'] = '正回购' if direction == '借' else '逆回购' if direction == '出' else None
    e['_confirm'](inquiry)
    changes = []
    if changed or inquiry['status'] != before['status']:
        inquiry['version'] = inquiry.get('version', 0) + 1
        inquiry['updated_message_id'] = message['message_id']
        inquiry['updated_at'] = message['message_time']
        revision = {'version': inquiry['version'], 'message_id': message['message_id'], 'fields': copy.deepcopy(inquiry['fields']),
                    'status': inquiry['status'], 'changed_fields': changed, 'field_sources': copy.deepcopy(inquiry['field_sources'])}
        inquiry.setdefault('history', []).append(revision)
        inquiry['history'] = inquiry['history'][-2:]
        changes.append({'event_type': 'update', 'inquiry_id': inquiry['inquiry_id'], 'revision': revision, 'amendment_direct': True})
    record['fields'] = copy.deepcopy(inquiry['fields'])
    record['version'] += 1
    record['updated_message_id'] = message['message_id']
    record['review_status'] = 'not_required'
    record.pop('baseline_fields', None)
    state['focus_id'] = inquiry['inquiry_id']
    return changes


_AM_ALL_FIELD = (r'(?:金额|本金|量|利率|价格|期限|清算|结算|交收|'
                 r'(?:本方|我方|对方|对手方|对手|你方|你们|借入方|出借方|融资方|出资方)?(?:的)?' + _AM_ACCOUNT_NOUN + r')')
# 相邻的可选空白不能并列（否则对长空白串回溯呈平方级）。空白只跟在已消费的词之后。
_AM_ALL = re.compile(
    r'^(?:(?:这|上面|刚才)?([一二两三四五六七八九十\d]{1,3})笔\s*)?'
    r'(?:(' + _AM_ALL_FIELD + r')\s*)?(?:全部都?|全都|都|全|所有都?|均|一起|all(?![a-z]))'
    r'(?:的)?(?:询价单?|成交单|成交(?=清算|结算|交收|改|调))?(?:笔)?(.*)$', re.I)
_AM_ALL_SET = r'(?:更正为|改为|改成|改到|改用|改|调整为|调整到|换成|换为)'
_AM_ALL_SETTLEMENT = re.compile(
    r'(?:(?:清算|结算|交收)\s*)?(?:' + _AM_ALL_SET + r'\s*)?(T\s*\+\s*[01]|[今明][天日](?:\s*\+\s*[01])?)',
    re.I)
# 整组指令前的应答词（“好的，全部成交”）只是装饰，整句仍按整组指令走提议方、私聊和版本门闩。
_AM_ACK_LEAD = re.compile(
    r'(?:好(?:的|滴|嘞|哒)?|ok(?:的|a|k+)?|可以(?:的)?|行|嗯+|收到|没问题|欧克|1(?!\d))[，,、。！!~～ ]*', re.I)


def am_settlement_values(term, message, e):
    """单笔与整组共用清算口径：基准日取今/明或明示日期，速度取 +N，原文另存。"""
    text = re.sub(r'^\s*(?:清算|结算|交收)\s*(?:' + _AM_ALL_SET + r')?\s*[:：]?\s*', '', str(term or '')).strip()
    if not text:
        return {}
    digit = re.search(r'\+\s*([01])\s*$', text)
    values = {'settlement_speed': 'T+' + digit[1] if digit else 'T+0', 'settlement_raw': text}
    try:
        today = date.fromisoformat(e['_date'](message))
    except (KeyError, TypeError, ValueError):
        return values
    head = re.sub(r'\s*\+\s*[01]\s*$', '', text)
    explicit = re.fullmatch(r'(?:(\d{4})[-/.年])?(0?[1-9]|1[0-2])[-/.月](0?[1-9]|[12]\d|3[01])日?', head)
    if explicit:
        try:
            values['settlement_base_date'] = date(int(explicit[1] or today.year), int(explicit[2]), int(explicit[3])).isoformat()
        except ValueError:
            pass
    elif head == '' or head.upper() == 'T' or head[:1] in ('今', '明'):
        values['settlement_base_date'] = (today + timedelta(days=int(head.startswith('明')))).isoformat()
    return values


def _am_all_ops(body, message, records, state, e):
    """批量修改只认一条完整且唯一的赋值指令，不能把合计额逐笔写入。"""
    settle = _AM_ALL_SETTLEMENT.fullmatch(body)
    if settle:
        values = am_settlement_values(settle[1], message, e)
        if 'settlement_base_date' not in values:
            return []
    else:
        numeric = re.fullmatch(r'(?:(?:金额|量|本金|利率|价格|期限)\s*)?' + _AM_ALL_SET +
                               r'\s*(?:隔夜|' + AM_NUM + r'\s*(?:' + AM_UNIT + r'|%|[DM天日月]|个月)?)',
                               body, re.I)
        if numeric:
            ops = am_operations(dict(message, raw_text=body), e)
            if len(ops) != 1 or ops[0]['operation'] != 'set' or ops[0]['field'] not in ('amount_wan', 'rate_pct', 'tenor'):
                return []
            field, value = ops[0]['field'], ops[0]['value']
            if field != 'tenor' and not e['_exact_money_terms'](
                    body, [value] if field == 'amount_wan' else [], [value] if field == 'rate_pct' else []):
                return []
            values = {field: value}
        else:
            account = re.fullmatch(
                r'(?:(?:本方|我方|对方|对手方|对手|你方|你们|借入方|出借方|融资方|出资方)(?:的)?)?'
                + _AM_ACCOUNT_NOUN + r'\s*' + _AM_ALL_SET + r'\s*[:：]?\s*([\w（）()—－-]{2,60})', body)
            if not account or not _am_guard('cg_account_shape_ok')(account[1], state):
                return []
            value = account[1]
            slots = [k for k in AM_ACCOUNT_DIRECT_FIELDS
                     if all(am_account_role_supported(k, value, dict(message, raw_text=body), r) for r in records)]
            if len(slots) != 1:
                return []
            other = next(k for k in AM_ACCOUNT_DIRECT_FIELDS if k != slots[0])
            if any(r['fields'].get(other) == value for r in records):
                return []
            values = {slots[0]: value}
    return [dict(field=key, operation='set', new_value=value, source_text=body) for key, value in values.items()]


def _am_collective(message, state, e):
    """只在当日私聊处理明确的整组动作。确认必须仍指向原提议的同一组同一版本。"""
    raw = _am_guard('cg_strip_broker')(message['raw_text']).strip().rstrip('。!！~～ ')
    if len(raw) > 200:
        return None
    raw = re.sub(r'[ \t\u3000]+', ' ', raw)
    prior = state.get('last_content') or {}
    match = _AM_ALL.fullmatch(raw)
    if not match:
        lead = _AM_ACK_LEAD.match(raw)
        if lead and 0 < lead.end() < len(raw):
            match = _AM_ALL.fullmatch(raw[lead.end():])
    body = ((match[2] or '') + match[3].lstrip()).strip() if match else ''
    pending = prior.get('kind') == 'deal_intent' and prior.get('inquiry_ids')
    accepting = pending and (_am_guard('cg_is_ack')(raw) or _am_guard('cg_is_ack_deal')(raw)
                             or (match and (not body or _am_guard('cg_is_ack')(body))))
    if not match and not accepting:
        return None
    report = bool(re.fullmatch(r'成交(?:了|哈)?|done|已成交|敲定', body, re.I))
    offering = bool(body and not report and _am_guard('cg_deal_intent')(body))
    changing = bool(_AM_ALL_SETTLEMENT.fullmatch(body) or re.match(
        r'^(?:' + _AM_ALL_FIELD + r'\s*)?(?:改|更正|换|调整|T\s*\+|[今明][天日]\s*\+)', body, re.I))
    if not (accepting or report or offering or changing):
        if match and (not body or _am_guard('cg_is_ack')(body)):
            return e['apply_events'](message, state, [{'event_type': 'noop'}])
        return None
    out = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if out.get('processing_status') != 'ok':
        return out
    analysis = {'intent': 'OTHER', 'target_resolution': 'explicit_all', 'target_quote_id': None,
                'candidate_quote_ids': [], 'target_inquiry_ids': []}
    out['message_analysis'] = analysis
    out['amendment_results'] = []

    def refuse(reason):
        analysis['target_warning'] = '整组操作的目标或要素不能唯一确认'
        out['processing_status'] = 'needs_clarification'
        out['issues'].append({'message_id': message['message_id'], 'code': reason})
        return out

    ref, supplied, error = am_reference(message)
    if (message.get('conversation_type') not in (None, 'private', 'single')
            or state.get('business_date') != e['_date'](message) or message.get('source_text_complete') is False
            or error or (supplied and not (accepting and ref == prior.get('message_id')))
            or message.get('target_quote_id') or message.get('target_ordinal') is not None
            or message.get('reply_snapshot') is not None):
        return refuse('REFERENCE_TARGET_CONFLICT')
    if (_am_guard('CG_NONASSERTIVE').search(raw) or _am_guard('CG_DEAL_NEGATION').search(raw)):
        analysis['observation_only'] = True
        return out
    current = out['state']
    registry = am_sync(current)
    active = [i for i in current['inquiries'] if i.get('status') not in ('cancelled', 'withdrawn')]
    if not active or (match and match[1] and _am_guard('cg_ordinal')(match[1], len(active)) != len(active)):
        return refuse('TARGET_AMBIGUOUS')
    ids = [i['inquiry_id'] for i in active]
    records = [registry[i['business_quote_id']] for i in active]
    if any(i.get('issues') or i['inquiry_id'] in current.get('blocked_inquiries', {})
           or not r.get('active') or r.get('review_status') == 'needs_clarification'
           or any(r.get(k) != current.get(k) for k in ('business_date', 'conversation_id', 'source_account_id'))
           for i, r in zip(active, records)):
        return refuse('TARGET_AMBIGUOUS')
    analysis.update(target_inquiry_ids=ids, candidate_quote_ids=[r['quote_id'] for r in records])
    if changing:
        ops = _am_all_ops(body, message, records, current, e)
        if not ops:
            return refuse('UNSUPPORTED_MONEY_TERM')
        changes = []
        for record in records:
            if any(record['fields'].get(op['field']) != op['new_value'] for op in ops):
                changes.extend(am_direct_apply(current, record, ops, message, e))
        analysis['intent'] = 'MODIFY'
        if ops[0]['field'] == 'settlement_speed':
            analysis['settlement_speed'] = ops[0]['new_value']
        out.update(e['_state_output'](current, changes, message))
        return out
    if any(any(i['fields'].get(k) in (None, '') for k in ('funding_direction', 'tenor', 'amount_wan', 'rate_pct'))
           for i in active):
        return refuse('TARGET_AMBIGUOUS')
    versions = [i['version'] for i in active]
    if offering:
        analysis['collective_proposal'] = dict(kind='deal_intent', message_id=message['message_id'],
            inquiry_ids=ids, versions=versions, proposer_direction=message['message_direction'],
            proposer_id=message['sender_id'])
        return out
    if pending and (ids != prior['inquiry_ids'] or versions != prior.get('versions')):
        return refuse('TARGET_AMBIGUOUS')
    source = (state.get('sources') or {}).get(prior.get('message_id')) or {}
    if (not pending and prior.get('kind') in ('proposal', 'deal_intent')):
        return refuse('TARGET_AMBIGUOUS')
    # 只有整组意向才有提议方。插话、稍等等普通上文的发言人不是提议方，改按每笔自身来源核对。
    same = bool(pending) and (
        prior.get('proposer_direction', source.get('message_direction')) == message['message_direction']
        or prior.get('proposer_id', source.get('sender_id')) == message['sender_id'])
    if not source or source.get('source_text_complete') is False or e['_privacy_filtered'](source):
        return refuse('TARGET_AMBIGUOUS')
    if not pending:
        # 普通应酬不是对侧提议。没有整组意向时，按每笔最近一次有效要素的发言方核对。
        for item in active:
            origin = state.get('sources', {}).get(item.get('updated_message_id') or item.get('created_message_id'))
            if not origin or origin.get('source_text_complete') is False or e['_privacy_filtered'](origin):
                return refuse('TARGET_AMBIGUOUS')
            if (origin.get('message_direction') == message['message_direction']
                    or origin.get('sender_id') == message['sender_id']):
                same = True
    analysis['ack_resolution'] = dict(kind='deal_intent', context_message_id=prior.get('message_id'),
        inquiry_ids=ids, effect='proposer_self_ack' if same else 'deal_confirmed')
    return out


def am_partial_exception(message, state, e):
    """局部例外句不按整组执行，也不跌落到被排除的单笔：原样留待核对。"""
    if (message['message_id'] in state.get('seen_message_ids', [])
            or not any(i.get('status') not in ('cancelled', 'withdrawn') for i in state.get('inquiries', []))
            or not _am_guard('cg_partial_exception')(message.get('raw_text'))):
        return None
    out = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if out.get('processing_status') != 'ok':
        return out
    out['processing_status'] = 'needs_clarification'
    out['issues'].append({'message_id': message['message_id'], 'code': 'TARGET_AMBIGUOUS'})
    out['message_analysis'] = {'intent': 'OTHER', 'target_quote_id': None, 'candidate_quote_ids': [],
                               'target_inquiry_ids': [], 'target_resolution': 'TARGET_PARTIAL_EXCEPTION',
                               'reply_to_message_id': am_reference(message)[0], 'observation_only': True,
                               'target_warning': '局部例外不能按整组执行，请逐笔确认'}
    out['amendment_results'] = []
    return out


def am_special(message, state, e, model_events=None, *, ordinal_target=None):
    exception = am_partial_exception(message, state, e)
    if exception is not None:
        return exception
    intent = am_intent(message)
    ref, present, ref_error = am_reference(message)
    if message['message_id'] not in state.get('seen_message_ids', []):
        issue = am_instruction_issue(message, state, e, ordinal_target=ordinal_target)
        if issue or _am_guard('cg_nonassertive_instruction')(message['raw_text']):
            out = e['apply_events'](message, state, [{'event_type': 'noop'}])
            if issue and out.get('processing_status') == 'ok':
                out['processing_status'] = 'needs_clarification'
                out['issues'].append({'message_id': message['message_id'], 'code': issue})
                out['message_analysis'] = {'intent': 'OTHER', 'target_quote_id': None, 'candidate_quote_ids': [],
                                           'target_resolution': issue, 'reply_to_message_id': ref}
                out['amendment_results'] = []
            return out
    if message['message_id'] not in state.get('seen_message_ids', []):
        collective = _am_collective(message, state, e)
        if collective is not None:
            return collective
    if not intent and (not present):
        return None
    state = copy.deepcopy(state)
    am_sync(state)
    preferred = None
    if am_condition_rules(message['raw_text']) and (not present) and (not message.get('target_quote_id')):
        events = e['_structured_quote_events'](message, state)
        if not events or len(events) != 1:
            return None
        preferred = events[0].get('base_quote_id')
        if not preferred:
            detail = events[0].get('quote_details', {})
            if events[0].get('fields') or any((detail.get(k) for k in ('tenor_min', 'tenor_max', 'tenor_options', 'amount_parts_wan', 'quote_party_raw'))):
                return None
            previous = state.get('last_message_id')
            candidates = []
            for qid in state.get('message_quote_links', {}).get(previous, []):
                record = state['business_quotes'].get(qid)
                if not record or record['entity_type'] != 'quote' or record['fields'].get('rate_pct') is None:
                    continue
                quote = next((q for q in state['quotes'] if q['quote_id'] == record['entity_id']), {})
                if quote.get('sender_id') == message['sender_id'] and quote.get('message_direction') == message['message_direction']:
                    candidates.append(qid)
            if len(candidates) != 1:
                return None
            preferred = candidates[0]
    if message['message_id'] in state.get('amendment_messages', {}):
        old = state.get('sources', {}).get(message['message_id'], {})
        old_raw = old.get('source_raw_text') if old.get('source_raw_text') is not None else old.get('raw_text')
        new_raw = message.get('source_raw_text') if message.get('source_raw_text') is not None else message.get('raw_text')
        digest = old.get('_raw_text_sha256')
        if digest:
            raw_same = (hashlib.sha256(str(new_raw or '').encode('utf-8')).hexdigest() == digest)
        else:
            raw_same = (old_raw == new_raw)
        if (not raw_same) or any((old.get(k) != message.get(k) for k in ('sender_id', 'message_direction', 'message_time', 'reply_to_message_id', 'reply_reference', 'target_quote_id'))):
            out = e['_state_output'](state, [], message, 'needs_clarification')
            out['message_analysis'] = {'intent': intent or 'OTHER', 'target_quote_id': None, 'candidate_quote_ids': [], 'target_resolution': 'MESSAGE_ID_CONTENT_CONFLICT', 'reply_to_message_id': ref}
            out['amendment_results'] = []
            return out
        cached = copy.deepcopy(state['amendment_messages'][message['message_id']])
        out = e['_state_output'](state, [], message, 'duplicate')
        out.update(cached)
        out['replayed'] = True
        return out
    if message['message_id'] in state.get('message_quote_links', {}):
        return e['apply_events'](message, state, [])
    if message['message_id'] in state.get('seen_message_ids', []):
        return None
    if intent == 'NEW_INQUIRY':
        fields = {}
        amounts = e['_amounts'](message['raw_text'])
        rates = e['_rates'](message['raw_text'])
        tenors = e['_source_tenors'](message['raw_text'])
        if len(amounts) == 1:
            fields['amount_wan'] = amounts[0]
        if len(rates) == 1:
            fields['rate_pct'] = rates[0]
        if len(tenors) == 1:
            fields['tenor'] = next(iter(tenors))
        dir_subj = _am_dir_subject(message['raw_text'], message, state)
        direction = e['_direction_from_source'](message, dir_subj)
        if direction:
            fields['funding_direction'] = direction
        fields.update({k: v for k, v in am_new_inquiry_accounts(message, direction, is_local=(message['message_direction'] == 'sent' or dir_subj == 'local')).items() if k not in fields})
        kind = 'quote' if re.search('(?:另开一笔|新开一笔|另一笔)\\s*出', message['raw_text']) else 'open'
        if kind == 'quote':
            fields = {k: v for k, v in fields.items() if not k.endswith('_raw')}
        ev = {'event_type': kind, 'fields': fields}
        if dir_subj != 'sender':
            ev['direction_subject'] = dir_subj
        return e['apply_events'](message, state, [ev])
    intent = intent or ('REMINDER' if re.search('提醒|催|通知|交易员|处理|看下|看一下', message['raw_text']) else 'OTHER')
    record, ids, resolution = am_target(message, state, e, use_focus=True, preferred_quote_id=preferred)
    if state.get('last_message_time') and e['_instant'](message) < e['_instant']({'message_time': state['last_message_time']}):
        record = None
        resolution = 'LATE_MESSAGE_REPLAY_REQUIRED'
    analysis = {'intent': intent, 'target_quote_id': record['quote_id'] if record else None, 'candidate_quote_ids': ids, 'target_resolution': resolution, 'reply_to_message_id': ref}
    proposals = []
    status = 'ok'
    changes = []
    if intent == 'MODIFY':
        status = 'needs_clarification'
        ops = am_operations(message, e)
        entity_change = bool(re.search('(?:户名|账户|帐户|产品|交易员|机构).{0,12}(?:改|换|更正)|(?:改|换|更正).{0,8}(?:户名|账户|帐户|产品|交易员|机构)', am_action_text(message['raw_text'])))
        pending_mid = None
        if record and not ops and not entity_change and record['entity_type'] == 'inquiry':
            # A modification held as TARGET_AMBIGUOUS is put onto the record this message names uniquely
            # ("只改第一笔X" / "改X那笔"); evidence is the held message itself, not the model.
            held_by = state.get('blocked_inquiries', {}).get(record['entity_id'])
            held_src = state.get('sources', {}).get(held_by) if held_by else None
            if held_src and record['entity_id'] in state.get('ambiguous_amendments', {}).get(held_by, []):
                held_ops = am_operations(held_src, e)
                if held_ops:
                    ops = [dict(op, source_text=held_src.get('raw_text'), source_message_id=held_by) for op in held_ops]
                    pending_mid = held_by
        assignment = (am_account_assignments(message, record, state)
                      if record and record['entity_type'] == 'inquiry' and not ops else [])
        if assignment:
            ops.extend(op for op in assignment if record['fields'].get(op['field']) != op['value'])
            if not ops:
                return e['apply_events'](message, state, [{'event_type': 'noop'}])
        if not assignment and record and model_events is None and (not ops or entity_change):
            return None
        errors = [] if record else [resolution]
        if not assignment and record and model_events is not None and (entity_change or not ops):
            proposed, proposal_errors = am_model_operations(model_events, record, message, e, ops, state)
            ops.extend(proposed)
            errors.extend(proposal_errors)
            if entity_change and (not any((op['field'].endswith('_raw') for op in ops))):
                errors.append('ENTITY_MODIFICATION_DETAILS_REQUIRED')
        candidate = copy.deepcopy(record['fields']) if record else {}
        if record and ops:
            merged_ops = []
            by_field = {}
            for op in ops:
                by_field.setdefault(op['field'], []).append(op)
            handled_fields = set()
            for op in ops:
                fld = op['field']
                f_ops = by_field[fld]
                if len(f_ops) == 2 and {o['operation'] for o in f_ops} == {'delta', 'set'}:
                    if fld in handled_fields:
                        continue
                    old_v = candidate.get(fld)
                    d_op = next(o for o in f_ops if o['operation'] == 'delta')
                    s_op = next(o for o in f_ops if o['operation'] == 'set')
                    d_val = d_op.get('delta')
                    s_val = s_op.get('value')
                    if (
                        old_v is not None
                        and not isinstance(old_v, bool)
                        and isinstance(old_v, (int, float))
                        and math.isfinite(old_v)
                        and d_val is not None
                        and not isinstance(d_val, bool)
                        and isinstance(d_val, (int, float))
                        and math.isfinite(d_val)
                        and s_val is not None
                        and not isinstance(s_val, bool)
                        and isinstance(s_val, (int, float))
                        and math.isfinite(s_val)
                        and abs(float(Decimal(str(old_v)) + Decimal(str(d_val))) - float(s_val)) < 1e-8
                    ):
                        combined = copy.deepcopy(d_op)
                        combined['source_text'] = f"{d_op.get('source_text', '')} / {s_op.get('source_text', '')}".strip(' /')
                        merged_ops.append(combined)
                        handled_fields.add(fld)
                        continue
                merged_ops.append(op)
            ops = merged_ops
        seen = set()
        invalid_fields = set()
        valid_fields = set()
        computed = []
        for op in ops:
            op = copy.deepcopy(op)
            field = op['field']
            old = candidate.get(field)
            op['old_value'] = old
            op.setdefault('delta', None)
            if not op.get('unit'):
                op['unit'] = '期限' if field == 'tenor' else '结构化条件'
            if field in seen:
                errors.append('MULTIPLE_OPERATIONS_FOR_FIELD')
                invalid_fields.add(field)
                valid_fields.discard(field)
                if record:
                    if field in record['fields']:
                        candidate[field] = copy.deepcopy(record['fields'][field])
                    else:
                        candidate.pop(field, None)
                continue
            seen.add(field)
            value = op.get('value')
            if op['operation'] == 'conditions':
                handler = globals().get('qc_price')
                if handler is None:
                    from huaxia.quote_conditions import qc_price as handler
                incoming = [dict(handler(c, candidate.get('rate_pct')), condition_source_message_ids=[message['message_id']]) for c in value]
                predicates = {(c['amount_condition']['operator'], c['amount_condition']['value']) for c in incoming}
                value = [c for c in candidate.get('pricing_conditions', []) if (c.get('amount_condition', {}).get('operator'), c.get('amount_condition', {}).get('value')) not in predicates] + incoming
            if any((isinstance(op.get(k), (int, float)) and (not math.isfinite(op[k])) for k in ('value', 'delta'))):
                errors.append('NUMERIC_VALUE_NOT_FINITE')
                op.update(value=None, delta=None, new_value=None)
                computed.append(op)
                continue
            if op['operation'] == 'delta':
                if old is None or isinstance(old, bool) or (not isinstance(old, (int, float))):
                    value = None
                    errors.append('BASE_VALUE_MISSING')
                else:
                    value = float(Decimal(str(old)) + Decimal(str(op['delta'])))
            if isinstance(value, (int, float)) and (not math.isfinite(value)):
                value = None
                errors.append('NUMERIC_VALUE_NOT_FINITE')
            op['new_value'] = value
            computed.append(op)
            if op['operation'] == 'clear' and field in AM_ACCOUNT_DIRECT_FIELDS:
                candidate[field] = None
                valid_fields.add(field)
                continue
            if value is not None:
                if field == 'amount_wan' and value <= 0:
                    errors.append('NONPOSITIVE_AMOUNT')
                elif field == 'rate_pct' and (not 0 <= value <= 100):
                    errors.append('RATE_OUT_OF_RANGE')
                else:
                    candidate[field] = value
                    valid_fields.add(field)
        if not ops:
            errors.append('MODIFICATION_DETAILS_REQUIRED')
        if record and any((o['field'] == 'rate_pct' and o['new_value'] is not None for o in computed)) and candidate.get('pricing_conditions'):
            handler = globals().get('qc_price')
            if handler is None:
                from huaxia.quote_conditions import qc_price as handler
            candidate['pricing_conditions'] = [dict(handler(c, candidate['rate_pct']), base_source_message_ids=[message['message_id']]) for c in candidate['pricing_conditions']]
        applied = bool(record and (valid_fields - invalid_fields))
        version = record['version'] if record else None
        blocked = state.get('blocked_inquiries', {})
        ambiguity = state.get('ambiguous_amendments', {})
        blocked_by = blocked.get(record['entity_id']) if record else None
        # M4: explicit numeric values (or an explicit account correction) with a unique target take effect directly.
        direct = bool(
            applied and record['entity_type'] == 'inquiry' and not errors
            and (not entity_change or any(o['field'] in AM_ACCOUNT_DIRECT_FIELDS for o in computed))
            and resolution in AM_DIRECT_RESOLUTIONS and computed
            and all((o['field'] in AM_DIRECT_FIELDS and o['operation'] in ('set', 'delta') and o.get('new_value') is not None)
                    or am_explicit_account_op(o, message) for o in computed)
            and (record.get('review_status') != 'needs_clarification' or (blocked_by and record['entity_id'] in ambiguity.get(blocked_by, [])))
            and (blocked_by is None or record['entity_id'] in ambiguity.get(blocked_by, []))
        )
        if direct:
            changes = am_direct_apply(state, record, computed, message, e)
            status = 'ok'
            if pending_mid:
                target_inq = next((i for i in state['inquiries'] if i['inquiry_id'] == record['entity_id']), None)
                for op in computed:
                    proof = (target_inq or {}).get('field_sources', {}).get(op['field'])
                    if isinstance(proof, dict):
                        proof['message_ids'] = [pending_mid, message['message_id']]
                        proof['kind'] = 'target_resolution'
            if blocked_by:
                candidates = ambiguity.get(blocked_by, [])
                blocked.pop(record['entity_id'], None)
                if re.search(r'保持|不变|原价|沿用', message['raw_text']):
                    for other in candidates:
                        if blocked.get(other) == blocked_by:
                            blocked.pop(other, None)
                            # The kept record leaves review together with its inquiry.
                            for held in state.get('business_quotes', {}).values():
                                if held.get('entity_type') == 'inquiry' and held.get('entity_id') == other and held.get('review_status') == 'needs_clarification':
                                    held['review_status'] = 'not_required'
                                    held.pop('baseline_fields', None)
                            kept = next((i for i in state['inquiries'] if i['inquiry_id'] == other), None)
                            if kept is not None and kept.get('status') == 'needs_clarification':
                                e['_confirm'](kept)
        elif applied:
            am_apply_candidate(state, record, record['fields'] if errors else candidate, message)
            changes = [{'event_type': 'amendment', 'quote_id': record['quote_id'], 'candidate_only': True}]
        elif record:
            if record['review_status'] != 'needs_clarification':
                record['baseline_fields'] = copy.deepcopy(record['fields'])
            record['review_status'] = 'needs_clarification'
            if record['entity_type'] == 'inquiry':
                state.setdefault('blocked_inquiries', {})[record['entity_id']] = message['message_id']
        proposal = {'message_id': message['message_id'], 'quote_id': record['quote_id'] if record else None, 'base_version': version, 'version': record['version'] if record else None, 'operations': computed, 'candidate_fields': candidate, 'processing_status': 'applied' if direct else 'needs_clarification', 'applied_to_candidate': applied, 'issues': [] if direct else list(dict.fromkeys(errors or ['AMENDMENT_REVIEW_REQUIRED']))}
        if direct:
            proposal['review_required'] = False
            proposal['source'] = 'target_resolution' if pending_mid else 'lexical'
            if pending_mid:
                proposal['resolved_message_id'] = pending_mid
        if not record and resolution == 'TARGET_AMBIGUOUS':
            # M2/P6: an amendment that cannot pick its target holds every candidate for clarification.
            entities = [state['business_quotes'][q]['entity_id'] for q in ids if q in state.get('business_quotes', {}) and state['business_quotes'][q]['entity_type'] == 'inquiry']
            if entities:
                state.setdefault('ambiguous_amendments', {})[message['message_id']] = entities
                for entity in entities:
                    state.setdefault('blocked_inquiries', {})[entity] = message['message_id']
                # The business records must agree with the held inquiries (review required).
                for q in ids:
                    held = state.get('business_quotes', {}).get(q)
                    if not held or held['entity_type'] != 'inquiry' or held['entity_id'] not in entities:
                        continue
                    if held.get('review_status') != 'needs_clarification':
                        held['baseline_fields'] = copy.deepcopy(held['fields'])
                    held['review_status'] = 'needs_clarification'
        proposals = [proposal]
    elif not record and present:
        status = 'needs_clarification'
    if record:
        state['message_quote_links'][message['message_id']] = [record['quote_id']]
        if intent == 'MODIFY' and message['message_id'] not in record['message_ids']:
            record['message_ids'].append(message['message_id'])
    e['_record_source'](state, message)
    state['version'] += 1
    state['last_message_id'] = message['message_id']
    if resolution != 'LATE_MESSAGE_REPLAY_REQUIRED':
        state['last_message_time'] = message['message_time']
    state['seen_message_ids'] = (state.get('seen_message_ids', []) + [message['message_id']])[-200:]
    extra = {'message_analysis': analysis, 'amendment_results': proposals}
    state.setdefault('amendment_messages', {})[message['message_id']] = copy.deepcopy(extra)
    out = e['_state_output'](state, changes, message, status)
    out.update(extra)
    if status == 'needs_clarification':
        out['issues'].append({'message_id': message['message_id'], 'code': proposals[0]['issues'][0] if proposals else resolution})
    return out


def _am_engine():
    if '_amounts' in globals() and '_confirm' in globals():
        return globals()
    from huaxia import context_engine
    return vars(context_engine)


def _am_full_restatement(inquiry, message, engine):
    handler = globals().get('cg_full_restatement')
    if handler is None:
        from huaxia.context_guards import cg_full_restatement as handler
    return handler(inquiry, message, engine)


def _am_guard(name):
    handler = globals().get(name)
    if handler is None:
        from huaxia import context_guards
        handler = getattr(context_guards, name)
    return handler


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
    if not _am_guard('cg_is_ack')(raw):
        # "好的，成交" / "可以，done" / "done" also accepts a pending proposal or modification.
        # “这笔，成交”只是把成交词指向当前这笔，同样要核对提议方，不能绕过自确认门闩。
        deal_text = re.sub(r'^\s*(?:这笔|本笔|该笔|那笔|这单)\s*[，,、 ]*', '', _am_guard('cg_strip_broker')(raw))
        context = state.get('last_content') or {}
        if not (context.get('kind') in ('proposal', 'modification', 'deal_intent')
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
    if ((context.get('proposer_direction') and message.get('message_direction') == context['proposer_direction'])
            or (context.get('proposer_id') and message.get('sender_id') == context['proposer_id'])):
        resolution['effect'] = 'proposer_self_ack'
        return resolution
    iid = context.get('inquiry_id')
    inq = next((i for i in state.get('inquiries', []) if i.get('inquiry_id') == iid and i.get('status') != 'cancelled'), None)
    if inq is None:
        return resolution
    if context.get('target_version') is not None and context['target_version'] != inq.get('version'):
        resolution['effect'] = 'target_held'
        return resolution
    if not am_response_allowed(message, state, context, inq):
        resolution['effect'] = 'target_held'
        return resolution
    if iid in state.get('blocked_inquiries', {}):
        resolution['effect'] = 'target_held'
        return resolution
    terms = context.get('terms') or {}
    proposed = state['sources'][context['message_id']]
    if (not terms or not set(terms) <= {'amount_wan', 'rate_pct', 'tenor'}
            or not engine['_exact_money_terms'](proposed['raw_text'],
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
        if len(set(ids))==1:state['active_business_quote_id']=ids[0]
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
    return out
