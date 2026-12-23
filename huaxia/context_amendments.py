"""Stable business IDs and evidence-bound, review-required amendment proposals."""
import copy
import hashlib
import math
import re
from decimal import Decimal, InvalidOperation

if 'amount_expression_spans' not in globals():
    from huaxia.amount_expression import amount_expression_spans, parse_amount_expression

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
if 'MONEY_UNIT_PATTERN' not in globals():
    from huaxia.amount_expression import MONEY_UNIT_PATTERN
AM_UNIT = MONEY_UNIT_PATTERN
AM_ASSIGN = r'(?:改量为|改金额为|改量成|改金额成|改量到|改金额到|改成|改为|改到|调整为|调整到|变成|总共|总计|合计|减到|增至|改)'
AM_NUMERIC_ASSIGN = re.compile(AM_ASSIGN + r'\s*(?=\d|(?:[A-Za-z]\s*)?[+\-]\s*\d)')
_AM_AMOUNT_SET = re.compile(
    r'(?:(?:金额|本金|总量|量|数量)\s*)?(?:' + AM_ASSIGN + r'|更正为|更正成|调整至|改为总额)\s*$')
_AM_AMOUNT_DELTA = re.compile(r'((?<![A-Za-z0-9.])[+\-]|增加|减少|多发|少发|加|减)\s*$')
_AM_FOREIGN_NUM = re.compile(
    r'(?:尾号|账号|帐号|户号|编号|约定号|债券代码|产品号|产品代码|券码|手机|电话|'
    r'券面(?:额|值)?|面额|面值|券数量|押券量|票面利率|票息|质押率|抵押率|'
    r'(?:押券|质押券|抵押券|质押品|抵押品|押品)(?:的)?(?:金额|数量|利率|价格|量)?|时间|到期日)'
    r'\s*(?:(?:修改|改|更正|调(?:整)?|换|变|加|减)(?:为|成|到|至)?|为|[:：=])?\s*[+\-]?\s*\d')
AM_PLEDGE_TYPES = re.compile(
    r'(?:^|[，,；;。\n]|[ \t])(?:只|仅)?(?:质押品|抵押品|押品|质押券|押券|压券|质押|押|压)'
    r'(?:类型|要求|类别)?(?:[ \t]*[:：])?(?:[ \t]*(?:只限|仅限|限制为|限定为|要求|只收|仅收|限|改为|改成|为|用))?'
    r'[ \t]*((?:(?:AAA|AA\+?)[ \t]*)?(?:国债|国开债|政金债|政策性金融债|金融债|利率债?|同业存单|存单|CD|信用债?|'
    r'地方政府债|地方债|商金债?|城投债|企业债|公司债|二级资本债|永续债|PPN))(?=(?:[ \t]*[。！!，,；;])?[ \t]*$)',
    re.I,
)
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
                'source_account_id':state.get('source_account_id',''),'conversation_id':state.get('conversation_id',''),
                'business_date':state.get('business_date',''),'counterparty_sender_id':item.get('counterparty_sender_id') or (item.get('sender_id') if item.get('message_direction')=='received' else None)})
            if record['review_status']!='needs_clarification':
                if record['fields'] is item['fields'] or record['fields']!=item['fields']:
                    record['fields']=copy.deepcopy(item['fields'])
                record['version']=max(record['version'],item.get('version',1),1)
            else:
                if item['fields'] is record['fields'] or item['fields']!=record['fields']:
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
    # 只有实际撤回通知中的原消息号才是引用。独立的报价、成交不借此改写原单。
    withdrawn = message.get('withdrawn_message_id')
    if withdrawn is not None:
        marker = globals().get('_SCOPE_WITHDRAWN')
        if marker is None:
            from huaxia.message_scope import _SCOPE_WITHDRAWN as marker
        if marker.match(message.get('raw_text') or ''):
            if not isinstance(withdrawn, str) or not withdrawn.strip():
                return None, True, 'REFERENCE_ID_INVALID'
            if mid and mid != withdrawn:
                return None, True, 'REFERENCE_ID_CONFLICT'
            mid = withdrawn
    present=bool(mid or ref)
    if message.get('reply_to_message_id') and ref.get('message_id') and message['reply_to_message_id']!=ref['message_id']:return None,True,'REFERENCE_ID_CONFLICT'
    if present and ref.get('status') in ('unresolved','ambiguous','unsupported'):return None,True,'REFERENCE_UNRESOLVED'
    snapshot = message.get('reply_snapshot')
    if snapshot is not None and not isinstance(snapshot, dict):
        return None, True, 'REFERENCE_INVALID'
    for data in (ref, snapshot or {}):
        sid = data.get('message_id')
        if sid is not None and (not isinstance(sid, str) or not sid.strip()):
            return None, True, 'REFERENCE_ID_INVALID'
        if sid and mid and sid != mid:
            return None, True, 'REFERENCE_ID_CONFLICT'
        if sid:
            mid, present = sid, True
        if data.get('status') in ('unresolved', 'ambiguous', 'unsupported'):
            return None, True, 'REFERENCE_UNRESOLVED'
        for field in ('source_account_id', 'conversation_id'):
            for value in (message.get('reference_' + field), data.get(field)):
                if value is not None and value != '' and value != message.get(field):
                    return None, True, 'REFERENCE_SCOPE_MISMATCH'
        for field in ('target_quote_id', 'target_ordinal'):
            if data.get(field) is not None and data[field] != message.get(field):
                return None, True, 'REFERENCE_TARGET_CONFLICT'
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


_AM_TOTAL_TAIL = re.compile(
    r'\s*(?:合计|总计|一共|总共|共计)(?:金额|本金|总量)?(?:了|哦|哈|啦|吧|啊)?[。！!\s]*$')


def _am_trailing_total(text, amounts):
    """后置合计须覆盖整个金额串，不把多笔分配、区间或未说明归属的数当作修改。"""
    return (len(amounts) == 1 and not text[:amounts[0][0]].strip()
            and bool(_AM_TOTAL_TAIL.fullmatch(text[amounts[0][1]:])))


def am_intent(message):
    original=_am_guard('cg_strip_broker')(message['raw_text']).strip()
    if re.match(r'^(?:麻烦|辛苦|帮我)?\s*(?:提醒|通知|转告|催)',original):return 'REMINDER'
    if '清空' in original and re.search(r'账户|帐户|产品|户名|户', original):
        return 'MODIFY'
    if re.search(r'不是单独发|原先.*笔.*的|并到.*笔|加在.*笔',original):return 'MODIFY'
    raw=am_action_text(original)
    if ('共' in raw or '计' in raw) and _am_trailing_total(raw, amount_expression_spans(raw)[0]):
        return 'MODIFY'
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


_AM_SETTLE_PLUS = re.compile(r'\+\s*[01](?![0-9A-Za-z.]|\s*(?:万|亿|元|bp))')


def _am_assigned_amounts(raw):
    """显式零量保留为一项无效操作，供原有整笔待核与应答拦截复用。"""
    amounts, invalid = amount_expression_spans(raw)
    rejected = []
    for a, b in invalid:
        if (_AM_AMOUNT_SET.search(raw[:a])
                and re.fullmatch(r'0+(?:\.0+)?\s*(?:' + AM_UNIT + r')?', raw[a:b], re.I)):
            amounts.append((a, b, 0.0, []))
        else:
            rejected.append((a, b))
    return sorted(amounts), rejected


def am_complete_numeric_change(text, e):
    """数字改值只接收完整的单一金额、利率、期限或清算表达式。"""
    if _AM_FOREIGN_NUM.search(text):
        return False
    amounts, invalid = _am_assigned_amounts(e['_money_numeric_source'](text))
    if invalid:
        return False
    endings = {a: b for a, b, _, _ in amounts}
    dates = {m.start(1): m.end(1) for m in e['_SETTLE_EXPLICIT_RE'].finditer(text) if m[1]}
    for m in AM_NUMERIC_ASSIGN.finditer(text):
        if m.end() in dates:
            continue
        if m.end() in endings:
            tail = text[endings[m.end()]:]
            if re.match(r'\s*(?:(?:还是|或(?:者)?|到|至|[+~\-/])\s*\d|左右|上下|多|以上|以下|以内|起|千|百)', tail):
                return False
            continue
        value = e['SETTLEMENT_TERM'].match(text, m.end()) or _AM_SETTLE_PLUS.match(text, m.end()) or AM_VALUE.match(text, m.end())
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
    intent = am_intent(message)
    if intent == 'NEW_INQUIRY':
        return None
    normalized = am_action_text(e['_norm'](raw))
    if (any(not e['SETTLEMENT_TERM'].fullmatch(m[0]) for m in e['SETTLEMENT_SPAN'].finditer(normalized))
            or (intent == 'MODIFY' and not am_complete_numeric_change(normalized, e))):
        return 'UNSUPPORTED_MONEY_TERM'
    if re.search(r'(?:清算日?|交收日?|结算日?|起息日?)\s*(?:调(?:整)?|改|更正)[为成至到]?\s*\d', normalized):
        if not e['extract_settlement_triple'](normalized, message).get('settlement_base_date'):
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
            # "只改第一笔，第二笔保持" / "调整第二笔利率为1.85%": 仅在动作前已剥离排除子句的 selector 内解析序数。
            ordinal_ids = am_ordinal_targets(selector, state, ids)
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


def am_amount(number, unit, e):
    if unit:
        return parse_amount_expression(f'{number}{unit}')[0]
    return parse_amount_expression(number, default_unit='w')[0]


def am_condition_rules(raw):
    handler=globals().get('qc_rules')
    if handler is None:
        from huaxia.quote_conditions import qc_rules as handler
    return handler(raw)[0]


def _am_amount_ops(raw):
    """一个金额串只产生一次操作。内部加号和已归属的金额均不可再用于调价。"""
    ops = []
    amounts, _ = _am_assigned_amounts(raw)
    if _am_trailing_total(raw, amounts):
        _, _, value, parts = amounts[0]
        operation = dict(field='amount_wan', operation='set', value=value, unit='万元', source_text=raw)
        if len(parts) > 1:
            operation['amount_parts_wan'] = parts
        return [operation], ''
    covered = list(raw)
    for index, (a, b, total, parts) in enumerate(amounts):
        covered[a:b] = ' ' * (b - a)
        before = raw[:a]
        assign = _AM_AMOUNT_SET.search(before)
        delta = _AM_AMOUNT_DELTA.search(before)
        if not (assign or delta):
            continue
        verb = assign or delta
        if re.search(r'(?:价格|价|利率|票息|折扣率?|折算|打折|期限|天数|清算|结算|交收|起息日)\s*$',
                     before[:verb.start()]):
            continue
        op = dict(field='amount_wan', unit='万元', source_text=raw[verb.start():b])
        if assign:
            op.update(operation='set', value=total)
            if index:
                old_a, old_b, old_total, _ = amounts[index - 1]
                if (not raw[old_b:verb.start()].strip()
                        and re.search(r'(?:金额|本金|数量|量)\s*从\s*$', raw[:old_a])):
                    op['expected_old_value'] = old_total
            if len(parts) > 1:
                op['amount_parts_wan'] = parts
        else:
            op.update(operation='delta', delta=-total if delta[1] in ('-', '减少', '少发', '减') else total)
        ops.append(op)
    rest = ''.join(covered)
    # 既有单笔增减语句允许整数万元简写，加号必须在金额串之外。
    for m in re.finditer(r'((?<![A-Za-z0-9.])[+\-]|增加|减少|多发|少发|加|减)\s*([1-9]\d*)(?![\d.%,A-Za-z])', rest):
        if (not re.search(r'(?:利率|价|折算|折扣|打折|天数|期限|清算|交收|起息日)\s*$', rest[:m.start()])
                and re.match(r'\s*(?:$|[。；;！!？?]|吧|哈|啊|了|发|押|借|出)', rest[m.end():])):
            value = float(m[2])
            ops.append(dict(field='amount_wan', operation='delta', unit='万元', source_text=m[0],
                            delta=-value if m[1] in ('-', '减少', '少发', '减') else value))
    return ops, rest


def am_operations(message, e):
    raw = am_action_text(e['_norm'](message['raw_text']))
    if not am_complete_numeric_change(raw, e):
        return []
    # 清算的加号和期限数字都不能参与金额运算。
    ops = []
    settle_matched = False
    for match in e['SETTLEMENT_TERM'].finditer(raw):
        settle_matched = True
        # 与整组清算同口径：“明天+0”是次日基准、T+0，原文和基准日一并保留。
        for field, value in am_settlement_values(match[0], message, e).items():
            ops.append({'field': field, 'operation': 'set', 'value': value, 'unit': '清算', 'source_text': match[0]})
    for span in (e['SETTLEMENT_SPAN'], e['UNSUPPORTED_TENOR']):
        raw = span.sub(lambda m: ' ' * len(m[0]), raw)
    if not settle_matched and '_SETTLE_EXPLICIT_RE' in e:
        for match in list(e['_SETTLE_EXPLICIT_RE'].finditer(raw)):
            term = match[1] or match[2]
            vals = am_settlement_values(term, message, e)
            if not vals.get('settlement_base_date'):
                return []
            if vals:
                for field, value in vals.items():
                    ops.append({'field': field, 'operation': 'set', 'value': value, 'unit': '清算', 'source_text': match[0]})
                raw = raw[:match.start()] + ' ' * (match.end() - match.start()) + raw[match.end():]
    conditions = am_condition_rules(raw)
    if conditions:
        return [{'field': 'pricing_conditions', 'operation': 'conditions', 'value': conditions, 'unit': '条件价', 'source_text': raw.strip()}]
    amount_ops, remaining = _am_amount_ops(raw)
    ops.extend(amount_ops)
    rate_raw = re.sub('[^，,；;\\n。]*(?:折扣|折算|打折|换券)[^，,；;\\n。]*', lambda match: ' ' * len(match[0]), remaining)
    for m in re.finditer('([+\\-]|增加|减少|上浮|下浮|上调|下调|加|减|降|涨)\\s*(' + AM_NUM + ')\\s*bp(?![A-Za-z0-9_])', rate_raw, re.I):
        sign = -1 if m[1] in ('-', '减少', '下浮', '下调', '减', '降') else 1
        ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * sign / 100), 'unit': '百分点', 'source_text': m[0]})

    if rate_raw.strip():
        rate_tail_guard = '(?!(?:[A-Za-z0-9_.%]|\\s*(?:(?:bp|kw|k|w|e)(?![A-Za-z0-9_])|亿元|万元|亿|万|元|千元|千|本金|金额|号|期|类|年|天|日|个月|折|个|只|笔)))'
        for m in re.finditer('(?:(利率|报价|价格|价)\\s*)?(?:改成|改为|改到|更正为|更正成|调整到|调整为|调到|调至|降到|降至|升到|升至|涨到|涨至|改(?:利率|价格)[成为到至]|改价|改)\\s*(' + AM_NUM + ')\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            if m[1] or m[3] or '.' in m[2]:
                ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(m[2]), 'unit': '%', 'source_text': m[0]})
        if not ops and re.fullmatch('\\d+\\.\\d+\\s*%?|\\d+\\s*%', rate_raw):
            ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(rate_raw.rstrip('%').strip()), 'unit': '%', 'source_text': rate_raw})
        if not any(o['field'] == 'rate_pct' for o in ops) and re.search(r'调整|修改|更正|改', rate_raw):
            for m in re.finditer(r'(利率|报价|价格|价)\s*为\s*(' + AM_NUM + r')\s*(%)?' + rate_tail_guard, rate_raw, re.I):
                if m.start() > 0 and re.search(r'调整|修改|更正|改', rate_raw[:m.start()]):
                    ops.append({'field': 'rate_pct', 'operation': 'set', 'value': float(m[2]), 'unit': '%', 'source_text': m[0]})
        for m in re.finditer('(?:利率|价格|价)?\\s*([+\\-])\\s*(\\d+\\.\\d+)\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * (-1 if m[1] == '-' else 1)), 'unit': '百分点', 'source_text': m[0]})
        for m in re.finditer('(?:利率|价格|价)\\s*(上调|下调|上浮|下浮|涨|降)(?!(?:到|至))\\s*(' + AM_NUM + ')\\s*(%)?' + rate_tail_guard, rate_raw, re.I):
            ops.append({'field': 'rate_pct', 'operation': 'delta', 'delta': float(Decimal(m[2]) * (-1 if m[1] in ('下调', '下浮', '降') else 1)), 'unit': '百分点', 'source_text': m[0]})
    m = re.search(r'(?:期限|天数)?\s*(?:改成|改为|改到|更正为|更正成|改)\s*(隔夜|[1-9]\d*\s*(?:[dDmM天日]|个月|月(?!\s*\d)))', raw)
    if m:
        ops.append({'field': 'tenor', 'operation': 'set', 'value': e['_tenor'](m[1]), 'unit': None, 'source_text': m[0]})
    else:
        days = re.search(r'天数\s*(?:改成|改为|改到|更正为|调整为|改)\s*([1-9]\d{0,2})(?=\s*(?:$|[，,。；;]))', raw)
        if days:
            ops.append(dict(field='tenor', operation='set', value=days[1] + 'D', unit='天', source_text=days[0]))
    if re.search(
        r'换券|(?:押券|抵押券|折扣|折算|打折).*?(?:改|换|加|减)'
        r'|(?:改|换|调(?:整)?)(?:成|为|到|一下|押|用)?\s*(?:国债|存单|信用债|利率债|打折|折扣)'
        r'|(?:打折|折扣)\s*-\s*' + AM_NUM,
        raw,
    ):
        value = {'change_raw': raw, 'verification_status': 'not_executed'}
        dm_minus = re.search(r'(?:打折|折扣)\s*-\s*(' + AM_NUM + r')\s*[%％]?', raw)
        dm = re.search(r'(?:折(?:扣|算)|打折).*?(?:改为|改成|改|调到)\s*(?:打\s*)?(' + AM_NUM + r')\s*(%|折)?', raw)
        if dm_minus:
            ratio = Decimal(1) - Decimal(dm_minus[1]) / 100
            if 0 <= ratio <= 1:
                value['discount_ratio'] = float(ratio)
                code = re.search(r'(?<!\d)(\d{6,12})(?:\.[A-Za-z]{2})?(?!\d)', raw)
                value['bond_code'] = code[1] if code else None
        elif dm:
            ratio = Decimal(dm[1])
            ratio = ratio / 100 if dm[2] == '%' or ratio > 10 else ratio / 10 if ratio > 1 else ratio
            value['discount_ratio'] = float(ratio)
            code = re.search(r'(?<!\d)(\d{6,12})(?:\.[A-Za-z]{2})?(?!\d)', raw)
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
    if (previous_fields.get('amount_wan') != fields.get('amount_wan')
            and 'amount_parts_wan' in fields
            and fields.get('amount_parts_wan') == previous_fields.get('amount_parts_wan')):
        fields = dict(fields, amount_parts_wan=[])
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


_AM_EXTERNAL_LICENSED_KW = ('信托', '财务公司', '金融租赁', '农商行', '城商行', '农信社', '消费金融', '投行')


def am_explicitly_external(name, profile=None):
    """Tier 0 且带同业理财、持牌外部机构或近邻名的户名。无品牌的裸产品名不算。"""
    text = str(name or '').strip()
    if not text:
        return False
    profile = profile or extract_identity_profile()
    if classify_institution_tier(text, profile):
        return False
    lookalike = globals().get('is_external_lookalike')
    if lookalike is None:
        from huaxia.identity import is_external_lookalike as lookalike
    return bool(
        lookalike(text, profile)
        or any(
            tok and tok in text for group in ('peer_wealth_managers', 'external_institution_keywords')
            for tok in (profile.get(group) or ())
        )
        or any(tok in text for tok in _AM_EXTERNAL_LICENSED_KW)
    )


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
    return bool(has_explicit_own_institution_evidence(value, profile)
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
            local = has_explicit_own_institution_evidence(product, profile)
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
        field = None
        if (clear_first and not tail) or tail == '清空':
            value, operation = None, 'clear'
        elif clear_first and tail:
            cand_field = am_labeled_account_field(label[1], message, record, None)
            if not cand_field or record['fields'].get(cand_field) != tail:
                return []
            value, operation, field = None, 'clear', cand_field
        else:
            verb = r'(?:为|是|用|改为|改成|换成|换为|改用|应为)' if correction else r'(?:更正为|改为|改成|换成|换为|改用|应为)'
            match = re.fullmatch(verb + r'\s*[:：]?\s*([\w（）()—－-]{2,60})', tail)
            if match:
                if not _am_guard('cg_account_shape_ok')(match[1], state):
                    return []
                value, operation = match[1], 'set'
            else:
                old_new = re.fullmatch(
                    r'([\w（）()—－-]{2,60}?)\s*(?:更正为|改为|改成|换成|换为|改用|应为)\s*[:：]?\s*([\w（）()—－-]{2,60})',
                    tail,
                )
                if not old_new or not _am_guard('cg_account_shape_ok')(old_new[2], state):
                    return []
                cand_field = am_labeled_account_field(label[1], message, record, old_new[2])
                if not cand_field or record['fields'].get(cand_field) != old_new[1]:
                    return []
                value, operation, field = old_new[2], 'set', cand_field
        if field is None:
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
        parts = op.get('amount_parts_wan') or []
        repartition = field == 'amount_wan' and parts and parts != inquiry['fields'].get('amount_parts_wan')
        if old == new and not stated_rate and not repartition:
            continue
        inquiry['fields'][field] = new
        if field == 'amount_wan' and (parts or 'amount_parts_wan' in inquiry['fields']):
            inquiry['fields']['amount_parts_wan'] = list(parts)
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
    if inherited:
        source_id = proof.get('quote_id') or before.get('source_quote_id')
        source = next((q for q in state.get('quotes', []) if q.get('quote_id') == source_id), None)
        terms_msg = (state.get('sources') or {}).get(proposal_id) if proposal_id else message
        pledge_changed = e['_update_quote_pledge'](inquiry, source, terms_msg or message)
        if pledge_changed:
            for key in ('collateral_types', 'rating_requirement_raw'):
                if before['fields'].get(key) != inquiry['fields'].get(key):
                    changed[key] = {'old': before['fields'].get(key), 'new': inquiry['fields'].get(key)}
        if 'amount_wan' in changed or pledge_changed:
            reprice = (reprice or awaiting_amount or not source
                       or not e['_quote_price_eligible'](source, inquiry, state, terms_msg))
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
    if changes:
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
    r'(?:(?:清算日?|结算日?|交收日?|起息日?)\s*)?'
    r'(?:(?:' + _AM_ALL_SET + r')\s*(T\s*\+\s*[01]|[今明][天日](?:\s*\+\s*[01])?|'
    r'(?:(?:\d{4}[-/.年])?(?:1[0-2]|0?[1-9])[-/.月](?:3[01]|[12]\d|0?[1-9])日?|\d{8})(?:\s*\+\s*[01])?|\+\s*[01])|'
    r'(T\s*\+\s*[01]|[今明][天日](?:\s*\+\s*[01])?|'
    r'(?:\d{4}[-/.年])?(?:0?[1-9]|1[0-2])[-/.月](?:0?[1-9]|[12]\d|3[01])日?\s*\+\s*[01]))',
    re.I,
)
_AM_ALL_CANCEL = re.compile(
    r'(?:撤单|撤销|撤回|撤了|撤|取消|作废|不用了|不要了|不做了|不借了|不出了|算了|withdraw)(?:吧|了|哈)?',
    re.I,
)
# 整组指令前的应答词（“好的，全部成交”“好吧，好的，全部成交”）只是装饰，整句仍按整组指令走提议方、私聊和版本门闩。
_AM_ACK_LEAD = re.compile(
    r'(?:好(?:的|吧|滴|嘞|哒|呀|啊)?|ok的|可以(?:的)?|行(?:吧|的)?|嗯+|收到|没问题|欧克|'
    r'(?<![A-Za-z0-9])(?:ok+(?:de|la|ay|a)?|hao(?:de|d|le|da|ba|ya)?|ouke|xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen)(?![A-Za-z0-9])|'
    r'(?<![A-Za-z0-9])1{1,6}(?=(?:[,，](?!\d)|[、。！!~～ ]+)))(?:[,，](?!\d)|[、。！!~～ ])*',
    re.I,
)


def am_settlement_values(term, message, e):
    """单笔与整组共用清算口径：基准日取今/明或明示日期，速度取 +N，原文另存。"""
    return e['_settlement_triple_from_term'](term, message)


def _am_all_ops(body, message, records, state, e):
    """批量修改只认一条完整且唯一的赋值指令，不能把合计额逐笔写入。"""
    settle = _AM_ALL_SETTLEMENT.fullmatch(body)
    if settle:
        values = am_settlement_values(settle[1] or settle[2], message, e)
        if 'settlement_base_date' not in values:
            return []
    else:
        amounts, invalid = amount_expression_spans(body)
        if invalid:
            return []
        assigned_amount = (len(amounts) == 1 and amounts[0][1] == len(body)
                           and _AM_AMOUNT_SET.fullmatch(body[:amounts[0][0]]))
        numeric = assigned_amount or re.fullmatch(r'(?:(?:金额|量|本金|利率|价格|期限)\s*)?' + _AM_ALL_SET +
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
            return [dict(ops[0], new_value=value, source_text=body)]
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
    rem = raw
    match = _AM_ALL.fullmatch(raw)
    if not match:
        while rem:
            lead = _AM_ACK_LEAD.match(rem)
            if not lead or lead.end() <= 0 or lead.end() >= len(rem):
                break
            rem = rem[lead.end():].lstrip()
            match = _AM_ALL.fullmatch(rem)
            if match:
                break
    body = ((match[2] or '') + match[3].lstrip()).strip() if match else ''
    pending = prior.get('kind') == 'deal_intent' and prior.get('inquiry_ids')
    accepting = pending and (_am_guard('cg_is_ack')(raw) or _am_guard('cg_is_ack_deal')(raw)
                             or (match and (not body or _am_guard('cg_is_ack')(body))))
    if not match and not accepting:
        return None
    cancelling = bool(match and body and _AM_ALL_CANCEL.fullmatch(body))
    report = bool(re.fullmatch(r'成交(?:了|哈|吧)?|done|已成交|发前台|前台已发|(?:这笔|这些)?定了|敲定', body, re.I))
    offering = bool(body and not report and not cancelling and _am_guard('cg_deal_intent')(body))
    changing = bool(not cancelling and (_AM_ALL_SETTLEMENT.fullmatch(body) or re.match(
        r'^(?:' + _AM_ALL_FIELD + r'\s*)?(?:改|更正|换|调整|T\s*\+|[今明][天日]\s*\+)', body, re.I)))
    if not (accepting or report or offering or changing or cancelling):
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
    focus = state.get('conversation_focus') or {}
    group = focus.get('group_ids') if focus.get('stage') == 'inquiry' else []
    scoped_report = bool(report and group and len(group) > 1 and focus.get('business_date') == state.get('business_date'))
    referenced_group = scoped_report and supplied and ref == focus.get('message_id')
    if (message.get('conversation_type') not in (None, 'private', 'single')
            or state.get('business_date') != e['_date'](message) or message.get('source_text_complete') is False
            or error or (supplied and not referenced_group and not (accepting and ref == prior.get('message_id')))
            or message.get('target_quote_id') or message.get('target_ordinal') is not None
            or message.get('reply_snapshot') is not None):
        return refuse('REFERENCE_TARGET_CONFLICT')
    check_text = rem if match else raw
    if _am_guard('CG_NONASSERTIVE').search(check_text) or (not cancelling and _am_guard('CG_DEAL_NEGATION').search(check_text)):
        analysis['observation_only'] = True
        return out
    current = out['state']
    registry = am_sync(current)
    active = [i for i in current['inquiries'] if i.get('status') not in ('cancelled', 'withdrawn')]
    if scoped_report:
        # 同轮整组确认只对本组成员有效，先前已成或其他在谈询价不得进入候选。
        by_id = {i['inquiry_id']: i for i in active}
        if len(set(group)) != len(group) or any(iid not in by_id for iid in group):
            return refuse('TARGET_AMBIGUOUS')
        active = [by_id[iid] for iid in group]
        if referenced_group:
            versions = [v for v in (state.get('turn_links') or {}).get(ref, []) if v[0] == 'inquiry']
            if versions != [['inquiry', i['inquiry_id'], i['version']] for i in active]:
                return refuse('REFERENCE_TARGET_CONFLICT')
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
    if cancelling:
        cancel_events = [{'event_type': 'cancel', 'target_id': iid} for iid in ids]
        cancelled_out = e['apply_events'](message, copy.deepcopy(state), cancel_events)
        if cancelled_out.get('processing_status') != 'ok':
            return refuse('TARGET_AMBIGUOUS')
        cancelled_out['message_analysis'] = {**analysis, 'intent': 'CANCEL'}
        cancelled_out['amendment_results'] = []
        return cancelled_out
    if changing:
        ops = _am_all_ops(body, message, records, current, e)
        if not ops:
            return refuse('UNSUPPORTED_MONEY_TERM')
        changes = []
        for record in records:
            if any(record['fields'].get(op['field']) != op['new_value']
                   or (op.get('amount_parts_wan') and op['amount_parts_wan'] != record['fields'].get('amount_parts_wan'))
                   for op in ops):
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


def am_deal_amount(message, state, e):
    """按成交当时的条款选单、验额；只提交差额指令，不回写父询价的意向金额。"""
    raw = _am_guard('cg_strip_broker')(message['raw_text']).strip()
    ref, supplied, error = am_reference(message)
    linked = {entry[1]: entry[2] for entry in (state.get('turn_links') or {}).get(ref, []) if entry[0] == 'deal'}
    trades = [d for d in state.get('deals') or [] if d.get('status') == 'confirmed']
    matched = [d for d in trades if ref and (ref in (d.get('source_message_id'), d.get('updated_message_id'))
                                             or d.get('deal_id') in linked)]
    explicit = bool(re.search(r'成交(?:单|的)?(?:量|金额|本金|数量)|(?:量|金额|本金|数量)改成交', raw))
    if not explicit and (not matched or not re.fullmatch(
            r'(?:(?:这|该|本)笔)?(?:成交单?)?(?:金额|量|本金|数量)?(?:改(?:成|为|到)?|调整[为到]|调至|加|减)'
            r'\s*[\d.,＋+kwWeE亿元万\s]+[。！!]?', raw, re.I)):
        return None
    if not supplied:
        focus = state.get('conversation_focus') or {}
        matched = [d for d in trades if focus.get('stage') == 'deal' and d['deal_id'] in (focus.get('ids') or [])]
    reject = globals().get('fb_fact')
    if reject is None:
        from huaxia.funding_blocks import fb_fact as reject
    def hold(code):
        return reject(message, state, e, code, warning='成交金额或来源待核，原单未变更')
    if (error or len(matched) != 1 or message.get('source_text_complete') is False
            or _am_guard('cg_nonassertive_instruction')(raw) or _am_guard('CG_CONDITION').search(raw)
            or _am_guard('CG_NEGATED').search(raw) or re.search(r'如果|[?？]|能否|是否|撤|取消|不改', raw)):
        return hold(error or 'DEAL_TARGET_UNRESOLVED')
    deal = matched[0]
    iid = deal.get('inquiry_id')
    inquiry = next((i for i in state['inquiries'] if i.get('inquiry_id') == iid), None)
    if (not inquiry or inquiry.get('status') == 'cancelled' or iid in state.get('blocked_inquiries', {})
            or not _am_guard('cg_bound_participant')(inquiry, message)
            or linked.get(deal['deal_id'], deal['version']) != deal['version']
            or message.get('target_quote_id') not in (None, inquiry.get('business_quote_id'))):
        return hold('REFERENCE_TARGET_CONFLICT')
    terms = deal['fields']
    ops = am_operations(message, e)
    if not explicit:
        if len(ops) != 1 or ops[0]['field'] != 'amount_wan':
            # “改+0”等清算不能仅凭加号当作本金变更。
            return None
        if (ref == inquiry.get('created_message_id') == deal.get('source_message_id')
                and not inquiry.get('source_quote_id') and state.get('business_date') == e['_date'](message)):
            # 同条明示完整要素并首次签单时，引用原要素单的一般纠错仍由原询价修订规则处理。
            return None
    if (len(ops) != 1 or ops[0]['field'] != 'amount_wan' or terms.get('amount_wan') is None
            or not re.fullmatch(r'(?:(?:这|该|本)笔)?(?:成交单?的?)?(?:金额|量|本金|数量)?'
                                r'(?:改(?:成|为|到)?|调整[为到]|调至|加|减|增加|减少)\s*[\d.,＋+kwWeE亿元万\s]+[。！!]?', raw, re.I)):
        return hold('DEAL_AMOUNT_UNRESOLVED')
    op = ops[0]
    amount = op.get('value')
    if op['operation'] == 'delta':
        amount = float(Decimal(str(terms['amount_wan'])) + Decimal(str(op['delta'])))
    if amount is None or not math.isfinite(amount) or amount <= 0:
        return hold('AMOUNT_BELOW_MIN')
    ceiling = (inquiry.get('fields') or {}).get('amount_wan')
    siblings = [d['fields'].get('amount_wan') for d in trades if d.get('inquiry_id') == iid and d is not deal]
    if ceiling is None or any(v is None for v in siblings):
        return hold('DEAL_AMOUNT_UNRESOLVED')
    total = sum((Decimal(str(v)) for v in siblings), Decimal(str(amount)))
    if total > Decimal(str(ceiling)):
        return hold('DEAL_AMOUNT_EXCEEDS_AVAILABLE')
    proof = (inquiry.get('field_sources') or {}).get('rate_pct') or {}
    source_id = proof.get('quote_id') or inquiry.get('source_quote_id')
    if source_id:
        quote = next((q for q in state['quotes'] if q['quote_id'] == source_id), None)
        candidate = dict(inquiry, fields=dict(inquiry['fields'], amount_wan=amount))
        if (not quote or quote.get('version', 1) != inquiry.get('source_quote_version', 1)
                or source_id in e['_interrupted_quote_refs'](state, message)
                or not e['_quote_price_eligible'](quote, candidate, state, message)
                or quote['fields'].get('amount_wan') is not None and total > Decimal(str(quote['fields']['amount_wan']))):
            return hold('QUOTE_CONDITIONS_UNMET')
    out = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if out['processing_status'] != 'ok':
        return out
    qid = inquiry.get('business_quote_id')
    amendment = dict(deal_id=deal['deal_id'], inquiry_id=iid, base_version=deal['version'], amount_wan=amount,
                     amount_parts_wan=list(op.get('amount_parts_wan') or []))
    out['message_analysis'] = dict(intent='MODIFY', target_quote_id=qid, target_inquiry_ids=[iid],
                                   target_resolution='quoted_message' if ref else 'unique_context',
                                   reply_to_message_id=ref, deal_amendment=amendment)
    if qid:
        out['state'].setdefault('message_quote_links', {})[message['message_id']] = [qid]
    out['amendment_results'] = [dict(message_id=message['message_id'], quote_id=qid, deal_id=deal['deal_id'],
        base_version=deal['version'], operations=[dict(op, old_value=terms['amount_wan'], new_value=amount)],
        candidate_fields=dict(terms, amount_wan=amount, amount_parts_wan=amendment['amount_parts_wan']),
        processing_status='applied', applied_to_candidate=False, review_required=False, source='deal', issues=[])]
    return out


def am_current_offer_change(message, state, e):
    """同一报价人的明确改量或改价只更新当轮唯一报价，保留其原始来源和位置。"""
    raw = _am_guard('cg_strip_broker')(message['raw_text']).strip()
    ref, supplied, error = am_reference(message)
    group = am_reference_links(message, state, ref) if supplied else state.get('active_offer_ids') or []
    if (error or len(group) != 1 or message.get('source_text_complete') is False
            or message.get('target_quote_id') not in (None, group[0]) or message.get('target_ordinal')
            or not re.fullmatch(r'(?:(?:这|该|本)笔)?(?:报价|行情)?(?:金额|量|数量|利率|价格|价)?'
                                r'(?:改(?:成|为|到)?|调整[为到]|调至)\s*[\d.,%％＋+kwWeE亿元万\s]+[。！!]?', raw, re.I)):
        return None
    quote = next((q for q in state.get('quotes', []) if q['quote_id'] == group[0]), None)
    if not quote or not any(quote['fields'].get(k) is not None for k in ('tenor', 'funding_direction', 'amount_wan', 'rate_pct')):
        return None
    reject = globals().get('fb_fact')
    if reject is None:
        from huaxia.funding_blocks import fb_fact as reject
    if any(quote.get(k) != message.get(k) for k in ('sender_id', 'message_direction')):
        return reject(message, state, e, 'REFERENCE_PARTICIPANT_MISMATCH', warning='当前报价不能由另一方修改')
    if (quote.get('review_status') == 'needs_clarification' or
            supplied and message.get('message_direction') == 'sent' and not quote.get('independent_offer')
            and state.get('business_date') == e['_date'](message)):
        # 历史候选尚未生效。后续修改仍在同一候选中累计，不能直接转为有效行情。
        return None
    if (quote.get('status') in ('cancelled', 'withdrawn') or quote.get('superseded_by_quote_id')
            or quote.get('condition_evaluation_required')
            or quote['quote_id'] in e['_interrupted_quote_refs'](state, message)):
        return reject(message, state, e, 'TARGET_INACTIVE', warning='原报价已失效或尚待核对')
    if ref and any(link[0] == 'quote' and link[1] == group[0] and link[2] != quote.get('version', 1)
                   for link in (state.get('turn_links') or {}).get(ref, [])):
        return reject(message, state, e, 'REFERENCE_TARGET_CONFLICT', warning='被引报价已有新版本，请核对当前档')
    ops = am_operations(message, e)
    if len(ops) != 1 or ops[0]['field'] not in ('amount_wan', 'rate_pct') or ops[0]['operation'] != 'set':
        return None
    op = ops[0]
    field = op['field']
    value = op['value']
    if (field == 'amount_wan' and value <= 0 or field == 'rate_pct' and not 0 <= value <= 100
            or not e['_exact_money_terms'](raw, [value] if field == 'amount_wan' else [],
                                          [value] if field == 'rate_pct' else [])):
        return None
    out = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if out['processing_status'] != 'ok':
        return out
    item = next(q for q in out['state']['quotes'] if q['quote_id'] == group[0])
    fields = item['fields']
    if fields.get(field) == value and (field != 'amount_wan' or (fields.get('amount_parts_wan') or []) == op.get('amount_parts_wan', [])):
        return out
    old = fields.get(field)
    fields[field] = value
    if field == 'amount_wan' and (op.get('amount_parts_wan') or 'amount_parts_wan' in fields):
        fields['amount_parts_wan'] = list(op.get('amount_parts_wan') or [])
    item.update(version=item.get('version', 1) + 1, updated_message_id=message['message_id'])
    item['field_sources'][field] = dict(message_ids=[message['message_id']], kind='explicit', evidence_complete=True)
    out['quote_results'] = [copy.deepcopy(item)]
    out['changes'] = [dict(event_type='quote', quote_id=group[0])]
    out['message_analysis'] = dict(intent='MODIFY', target_quote_id=group[0], reply_to_message_id=ref,
                                   target_resolution='quoted_message' if ref else 'unique_context')
    out['independent_market'] = True
    out['amendment_results'] = [dict(
        message_id=message['message_id'], quote_id=group[0], base_version=item['version'] - 1,
        version=item['version'], operations=[dict(op, old_value=old, new_value=value, delta=None)],
        candidate_fields=copy.deepcopy(fields), processing_status='applied', applied_to_candidate=False,
        review_required=False, source='lexical', issues=[])]
    return out


def _am_defer_terms(state, record, message, e, candidate, computed, analysis):
    """验价失败或要求确认的分户、改期保留独立候选，不改已生效的量价与来源。"""
    inq = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == record['entity_id']), None)
    if not inq:
        return None
    fields = {op['field'] for op in computed}
    proof = (inq.get('field_sources') or {}).get('rate_pct') or {}
    qid = proof.get('quote_id') or inq.get('source_quote_id')
    source = next((q for q in state.get('quotes', []) if q.get('quote_id') == qid), None)
    if (proof.get('kind') == 'matched_quote' and 'rate_pct' not in fields
            and fields.intersection(('amount_wan', 'collateral_conditions', 'tenor'))):
        # candidate 是原单的独立副本。换押时把验价所使用的押品、评级同步到待确认候选。
        trial = dict(inq, fields=candidate, field_sources=copy.deepcopy(inq.get('field_sources') or {}))
        e['_update_quote_pledge'](trial, source, message)
        active = (source and source.get('version', 1) == inq.get('source_quote_version', source.get('version', 1))
                  and source.get('status') not in ('withdrawn', 'cancelled') and not source.get('superseded_by_quote_id')
                  and qid not in e['_interrupted_quote_refs'](state, message))
        # 普通未成草稿直接改本金，低于原起量时由原改量流程清空继承价。
        # 分档承价、已成单和分户提议均不得用这条规则覆盖生效条款。
        if (active and fields == {'amount_wan'} and not computed[0].get('amount_parts_wan')
                and inq.get('status') == 'draft' and not source.get('independent_offer')
                and source.get('min_ticket_wan') and candidate['amount_wan'] < source['min_ticket_wan']
                and not any(d.get('inquiry_id') == inq['inquiry_id'] for d in state.get('deals') or [])):
            return None
        if not active or not e['_quote_price_eligible'](source, trial, state, message):
            candidate['rate_pct'] = None
            return 'QUOTE_CONDITIONS_UNMET'
    if not (fields == {'tenor'} or fields == {'amount_wan'} and computed[0].get('amount_parts_wan')):
        return None
    if fields == {'tenor'} and not qid:
        # 未承接行情的独立询价沿用明示期限纠错；承价档位更换必须重议。
        return None
    raw = message['raw_text']
    if fields == {'amount_wan'} and re.search(r'合计|总计|一共|总共|共计', raw) and not re.search(
            r'改|调|更正|加|减|替换|换成|变成|待定|能否|是否|[?？]', raw):
        # 独立报出合计是赋值。与“这笔本金改成若干分户”的待确认提议分开。
        return None
    if inq.get('status') == 'confirmed' and message.get('source_text_complete') is not False:
        signed = [d for d in state.get('deals') or [] if d.get('inquiry_id') == inq['inquiry_id']]
        if len(signed) <= 1 and (not signed or signed[0].get('status') == 'confirmed'):
            # 要素确认的唯一目标按既有明确指令改单，不凭分户修改新签成交。草稿仍等对方确认。
            if fields == {'amount_wan'} and e['_exact_money_terms'](raw, [candidate['amount_wan']], []):
                # 已有明确的空账本禁止因改量补签。首次同步无账本的已确认询价仍按部署成单条件核验。
                if not signed and ('deals' in state or state.get('deal_seq') or state.get('withdrawn_deal_inquiries')):
                    analysis['confirmed_terms_only'] = True
                return None
            if (signed and fields == {'tenor'} and proof.get('kind') == 'explicit' and am_reference(message)[0]
                    and e['_source_tenors'](raw) == {candidate['tenor']}):
                return None
    analysis['pending_proposal'] = dict(kind='modification', inquiry_id=inq['inquiry_id'],
        proposer_id=message['sender_id'], proposer_direction=message['message_direction'], target_version=inq['version'],
        terms={key: candidate[key] for key in fields}, source_quote_id=qid,
        source_quote_version=inq.get('source_quote_version'))
    return 'AMENDMENT_REVIEW_REQUIRED'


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
        if state.get('business_date') != e['_date'](message):
            out = e['apply_events'](message, state, [{'event_type': 'noop'}])
            out['processing_status'] = 'needs_clarification'
            out['issues'].append({'message_id': message['message_id'], 'code': 'CROSS_DAY_NEW_QUOTE'})
            out['message_analysis'] = {'intent': 'OTHER', 'observation_only': True,
                                       'target_resolution': 'CROSS_DAY_NEW_QUOTE'}
            return out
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
            if 'expected_old_value' in op and old != op['expected_old_value']:
                errors.append('AMOUNT_BASE_MISMATCH')
                op['new_value'] = None
                computed.append(op)
                continue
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
            if op.get('below_min'):
                errors.append('AMOUNT_BELOW_MIN')
                op['new_value'] = None
                computed.append(op)
                continue
            if op['operation'] == 'delta':
                if old is None or isinstance(old, bool) or (not isinstance(old, (int, float))):
                    value = None
                    errors.append('BASE_VALUE_MISSING')
                elif field == 'amount_wan' and abs(op['delta']) <= 0:
                    value = None
                    errors.append('AMOUNT_BELOW_MIN')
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
                    if field == 'amount_wan' and (op.get('amount_parts_wan') or (
                            old != value and 'amount_parts_wan' in candidate)):
                        candidate['amount_parts_wan'] = list(op.get('amount_parts_wan') or [])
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
        deferred = None
        if (record and record['entity_type'] == 'inquiry' and applied and not errors
                and record['review_status'] != 'needs_clarification' and not blocked_by):
            deferred = _am_defer_terms(state, record, message, e, candidate, computed, analysis)
        if deferred:
            direct = False
            errors.append(deferred)
            analysis['candidate_only'] = True
            if deferred == 'QUOTE_CONDITIONS_UNMET':
                analysis['observation_only'] = True
        elif direct:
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
        if intent == 'MODIFY' and not analysis.get('candidate_only') and message['message_id'] not in record['message_ids']:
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
