"""资金修订操作提取、直接落账、批量整组操作与特例归约。"""

import copy
import hashlib
import math
import re
from decimal import Decimal

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.amount_expression import amount_expression_spans
    from huaxia.identity import extract_identity_profile
    from huaxia.money_amendments.targets import (
        AM_ACCOUNT_DIRECT_FIELDS, AM_DIRECT_FIELDS, AM_DIRECT_RESOLUTIONS, AM_FIELDS, AM_NUM,
        AM_PLEDGE_TYPES, AM_UNIT, _AM_ACCOUNT_NOUN, _AM_ACK_LEAD, _AM_AMOUNT_DELTA, _AM_AMOUNT_SET,
        _am_assigned_amounts, _am_dir_subject, _am_guard, _am_trailing_total, am_account_label_pattern,
        am_account_role_supported, am_action_text, am_complete_numeric_change, am_condition_rules,
        am_explicit_account_op, am_explicit_reference, am_instruction_issue, am_intent, am_keep_event,
        am_labeled_account_field, am_new_inquiry_accounts, am_reference, am_reference_links,
        am_settlement_values, am_sync, am_target,
    )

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
