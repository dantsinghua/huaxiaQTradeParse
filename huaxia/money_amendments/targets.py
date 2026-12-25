"""资金修订常量、引用与目标定位、账户标签识别及护栏桥接。"""

import copy
import hashlib
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.amount_expression import MONEY_UNIT_PATTERN, amount_expression_spans, parse_amount_expression
    from huaxia.identity import (
        classify_institution_tier, extract_identity_profile, has_explicit_own_institution_evidence,
    )
    from huaxia.funding_blocks import _fb_dir_subject

def _am_dir_subject(raw, message, state=None):
    return _fb_dir_subject(raw, message, state)


AM_FIELDS = {'our_account_raw', 'counterparty_institution_raw', 'tenor', 'funding_direction', 'counterparty_trader_raw', 'amount_wan', 'rate_pct', 'collateral_conditions', 'our_trader_raw', 'counterparty_account_raw'}

AM_NUM = r'\d+(?:\.\d+)?'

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
