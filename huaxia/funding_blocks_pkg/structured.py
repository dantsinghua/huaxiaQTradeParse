"""资金结构化轮次主调度、库存/出资人回退与报价批注。"""

import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.identity import extract_identity_profile, has_explicit_own_institution_evidence
    from huaxia.funding_blocks_pkg.terms import (
        FB_ACTION, FB_AMOUNT, FB_GRADE, FB_OFFER_INTERRUPTED, FB_PAYEE, FB_PUBLICATION, FB_TENOR,
        _fb_dir_subject, fb_composite_rate, fb_draft_supplement, fb_fact, fb_summed_inquiry,
    )
    from huaxia.funding_blocks_pkg.inquiries import (
        fb_allocation, fb_board, fb_counter_request, fb_direct_inquiry, fb_distinct_amounts,
        fb_independent_quote, fb_list, fb_market_terms, fb_offer_selection, fb_offers_with_conditions,
        fb_pending_rate_turn, fb_quote_reply, fb_resolve_amount, fb_split_plan,
    )

def _fb_offer_scope(message, state):
    links = globals().get('_reference_ids')
    if links is None:
        from huaxia.repo_parser.targets import _reference_ids as links
    ids, error = links(message, state)
    if error:
        return [], error
    if ids is not None and not ids:
        return [], 'REFERENCE_NOT_FOUND'
    named = message.get('target_quote_id')
    if named:
        if not isinstance(named, str) or named not in (state.get('business_quotes') or {}):
            return [], 'TARGET_NOT_FOUND'
        if ids is not None and named not in ids:
            return [], 'REFERENCE_TARGET_CONFLICT'
        ids = [named]
    return ids, ''


def _fb_new_tenor_or_reply(message, state, e, guard, raw):
    """引用提供对话关系。新期限的独立报价不继承被引行情的业务编号、量价或产品。"""
    if (message.get('target_ordinal')
            or message.get('conversation_type') == 'group'
            or message.get('source_text_complete') is False or '\n' in raw or len(raw) > 180):
        return None
    initial = not (state.get('quotes') or state.get('inquiries') or message.get('historical_reference_id'))
    if initial and not re.search(r'^(?:另(?:出|借|融入|融出)|再报)|[+＋]|[，,]\d{3}(?:[.．]\d+)?', raw):
        return None
    text = e['_norm'](raw).strip().rstrip('。!！?？~～ ')
    text = re.sub(r'(?:来不来|要不要|接不接|拿不拿|可以吗|行不行|行吗|可以不|可否|怎么样|如何)$', '', text).rstrip()
    periods = list(FB_TENOR.finditer(text))
    if len(periods) > 1 or (not periods and '+' not in text):
        return None
    # 只接管纯报价；改量、问句、成交、押券清单和多笔指令仍须走各自的目标核验。
    if guard('CG_NEW_ORDER').search(text) or re.search(r'^(?:另开|另起|新开|新增)(?:一笔)?', text):
        # 保留新单动词和主体，交给 am_special 判定是新行情还是新询价。
        return None
    body = re.sub(r'^(?:再报(?:一笔)?|另(?=出|借|融入|融出))\s*', '', text)
    new_offer = body != text or bool(message.get('historical_reference_id'))
    rest = FB_TENOR.sub(' ', body)
    rest = re.sub(r'借出|出借|融出|融入|报价|利率|借|出', ' ', rest)
    if re.search(r'[^\d.,%+eEwWkK亿元万千个\s]', rest):
        return None
    rates, amounts = e['_rates'](text), e['_amounts'](text)
    if (len(rates) > 1 or len(amounts) > 1 or not e['_exact_money_terms'](text, amounts, rates)
            or not (rates or amounts or FB_TENOR.fullmatch(body))):
        return None
    tenor = e['_tenor'](periods[0][0]) if periods else None
    if not tenor and not (rates and amounts and e['_amount_sums'](text)):
        return None
    direction = e['_direction_from_source'](message, 'sender')
    if initial:
        # 独立的分户金额与利率可先记录报价，缺少期限或方向不能补造，也不能触发成交。
        # 同时具备方向、期限的分户报价交给 fb_summed_inquiry 建立一笔询价。
        grouped = e['_amount_sums'](text)
        if (not amounts or not rates or (grouped and direction and tenor)
                or (not grouped and not (direction and tenor))
                or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot', 'target_quote_id'))):
            return None
        fields = {'amount_wan': amounts[0], 'rate_pct': rates[0]}
        if tenor:
            fields['tenor'] = tenor
        if direction:
            fields['funding_direction'] = direction
        result = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields}])
        if result.get('processing_status') == 'ok' and result.get('quote_results'):
            result['independent_market'] = True
            return result
        return None
    ids, error = _fb_offer_scope(message, state)
    if error:
        return fb_fact(message, state, e, error, warning='报价引用无法核实，未变更原单')
    active = [q for q in [*state.get('quotes', []), *state.get('inquiries', [])]
              if q.get('status') not in ('cancelled', 'withdrawn') and not q.get('superseded_by_quote_id')
              and (ids is None or q.get('business_quote_id') in ids or q.get('quote_id') in ids)]
    terms = {q['fields']['tenor'] for q in active if q['fields'].get('tenor')}
    if tenor and (new_offer or (terms and tenor not in terms)):
        if state.get('business_date') != e['_date'](message):
            return fb_fact(message, state, e, 'CROSS_DAY_NEW_QUOTE', warning='跨日引用不能在旧交易日新增报价')
        fields = {'tenor': tenor}
        if rates:
            fields['rate_pct'] = rates[0]
        if amounts:
            fields['amount_wan'] = amounts[0]
        if direction:
            fields['funding_direction'] = direction
        result = e['apply_events'](message, state, [{'event_type': 'quote', 'fields': fields}])
        if result.get('processing_status') == 'ok' and result.get('quote_results'):
            result['independent_market'] = True
            for q in result['quote_results'] + result['state']['quotes']:
                if q.get('source_message_id') == message['message_id']:
                    q.update(independent_offer=True, publication=True)
        return result
    if new_offer or not rates or not amounts or not e['_amount_sums'](text):
        return None
    # 已有明确在谈对象的对手复合报量。禁止改写已成交、待审或另一方向的单。
    candidates = [q for q in active if q.get('inquiry_id') and q.get('status') == 'draft'
                  and (not tenor or q['fields'].get('tenor') == tenor)
                  and (not direction or q['fields'].get('funding_direction') == direction)]
    if len(candidates) != 1:
        return None
    target = candidates[0]
    origin = state.get('sources', {}).get(target.get('created_message_id')) or {}
    if (not origin or origin.get('message_direction') == message['message_direction']
            or not guard('cg_bound_participant')(target, message)
            or target['inquiry_id'] in state.get('blocked_inquiries', {})
            or any(d.get('inquiry_id') == target['inquiry_id'] for d in state.get('deals', []))):
        return None
    event = {'event_type': 'update', 'target_id': target['inquiry_id'],
             'fields': {'amount_wan': amounts[0], 'rate_pct': rates[0]},
             'field_sources': {k: [message['message_id']] for k in ('amount_wan', 'rate_pct')}}
    result = e['apply_events'](message, state, [event])
    result['targets_reconciled'] = True
    return result


_FB_INVENTORY_DAY = re.compile(
    r'[(（]\s*(?:(?:今|明)[天日]|下?周[一二三四五六日天]|跨[月季年节]|'
    r'(?:[12]?\d|3[01])[日号]|到期)(?:到期)?\s*[)）]')


def _fb_inventory(message, state, e, raw):
    """逐行只报方向、期限和余量。行情之间不串价，也不把总额拆成产品询价。"""
    lines = [s.strip() for s in re.split(r'[\n;；]', raw) if s.strip()]
    if not 2 <= len(lines) <= 40:
        return None
    events, tenors, directions = [], set(), set()
    for line in lines:
        if len(line) > 120:
            return None
        # 仅接受括号内的日历备注。价格、押品、早还、账户等限定需走原有规则。
        body = _FB_INVENTORY_DAY.sub(' ', line)
        terms = e['_source_tenors'](body)
        amounts = e['_amounts'](body)
        if len(terms) != 1 or len(amounts) != 1 or e['_rates'](body):
            return None
        if not e['_exact_money_terms'](body, amounts, ()):
            return None
        direction = e['_direction_from_source'](dict(message, raw_text=body), 'sender')
        rest, count = re.subn(r'借出|出借|融出|融入|借|出', '', body)
        if not direction or count != 1:
            return None
        amount, n = FB_TENOR.subn(' ', rest)
        if n != 1 or not re.fullmatch(r'[\d.,，\s＋+kwe千万亿元]+', amount, re.I):
            return None
        term, = terms
        tenors.add(term)
        directions.add(direction)
        events.append({'event_type': 'quote', 'fields': {
            'funding_direction': direction, 'tenor': term, 'amount_wan': amounts[0]}})
    if len(tenors) != len(lines) or len(directions) != 1:
        return None
    result = e['apply_events'](message, state, events)
    if result.get('processing_status') == 'ok' and len(result.get('quote_results', [])) == len(lines):
        result['independent_market'] = True
        return result
    return None


def _fb_lender_name(message, state, e, guard, raw):
    """对方单独发来出资产品。只补齐已在谈、已报本方户而缺出资户的唯一询价。"""
    if (message['message_direction'] != 'received' or message.get('conversation_type') == 'group'
            or not re.fullmatch(r'[\w（）()—－-]{3,48}', raw)
            or not guard('cg_account_shape_ok')(raw, state)
            or guard('CG_ANY_INSTRUCTION').search(raw) or guard('CG_ACCOUNT_QUESTION').search(raw)
            or guard('CG_NONASSERTIVE').search(raw) or guard('CG_DEAL_NEGATION').search(raw)
            or re.search(r'给|发|等我|等下|等待|稍等|收到|看看|谢谢|辛苦|老板|老师|宝宝|打款|开户|收款|还款|成交'
                         r'|暂时|暂缓|先用|待定|取消|撤|拒绝|不用|稍后|不要|并非|不是|还没|不行', raw)
            or not re.search(r'[a-zA-Z\u4e00-\u9fff]{2}', raw)
            or has_explicit_own_institution_evidence(raw, extract_identity_profile(message, state))
            or not re.search(r'(?:宝|年金|组合|专户|资产管理计划|信托计划|定向计划|[一二三四五六七八九十\d]+号)$', raw)):
        return None
    candidates = []
    for item in state['inquiries']:
        fields = item['fields']
        if (item.get('status') == 'draft' and not fields.get('counterparty_account_raw')
                and all(fields.get(k) not in ('', None) for k in ('our_account_raw', 'tenor', 'amount_wan', 'rate_pct'))
                and guard('cg_account_slot')(raw, message, fields.get('funding_direction')) == 'counterparty_account_raw'):
            candidates.append(item)
    if len(candidates) != 1:
        return None
    item = candidates[0]
    iid = item['inquiry_id']
    if (item.get('issues') or item.get('review_status') == 'needs_clarification'
            or state.get('focus_id') != iid or iid in state.get('blocked_inquiries', {})
            or not guard('cg_bound_participant')(item, message)
            or any(d.get('inquiry_id') == iid for d in state.get('deals') or [])
            or any(raw == i['fields'].get(k) for i in state['inquiries']
                   for k in ('our_account_raw', 'counterparty_account_raw'))):
        return None
    result = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': iid,
        'fields': {'counterparty_account_raw': raw},
        'field_sources': {'counterparty_account_raw': [message['message_id']]}}])
    return result if result.get('processing_status') == 'ok' else None


def _fb_detached_followup(message, state, e, guard, raw):
    """最新话题是独立行情时，不能把未点名的要素投给另一张旧询价。"""
    if (not state.get('inquiries') or not state.get('quotes')
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                            'target_quote_id', 'target_ordinal'))
            or guard('CG_ORDINAL').search(raw) or e['_source_tenors'](raw)
            or re.search(r'这[一二两三四五六七八九十\d]*笔|询价|成交单|[报行][价情]|全[部都]?|都|均|一起|all\b', raw, re.I)):
        return False
    group = state.get('active_offer_ids', [state.get('active_business_quote_id')])
    instruction = re.search(r'改|更正|调量|调价|合计|总计|总共|共计|一共|成交|done\b', raw, re.I)
    if group and not any(q.get('quote_id') in group and (q.get('independent_offer') or 'active_offer_ids' in state and instruction)
               and any(q.get('fields', {}).get(k) is not None for k in ('tenor', 'funding_direction', 'amount_wan', 'rate_pct'))
               and q.get('status') not in ('withdrawn', 'cancelled') and not q.get('superseded_by_quote_id')
               for q in state['quotes']):
        return False
    if any(i['fields'].get(k) and i['fields'][k] in raw for i in state['inquiries']
           for k in ('our_account_raw', 'counterparty_account_raw')):
        return False
    return bool(guard('cg_account_shape_ok')(raw, state) or instruction)


def fb_structured_turn(message, state, e, guard):
    """仅处理能够独立确定的清单、分配、条件及价目表。普通对话仍由原有目标规则处理。"""
    raw = guard('cg_strip_broker')(message['raw_text']).strip()
    if '\n' in raw and state.get('inquiries') and FB_PAYEE.search(raw):
        active = [i for i in state['inquiries'] if i['status'] != 'cancelled']
        _, split = fb_split_plan(message, state, e, active)
        if split is not None:
            if not split:
                return fb_fact(message, state, e, 'SPLIT_PAYMENT_CONFLICT', warning='拆分的笔数、账户、期限或金额不一致，请核对')
            return e['apply_events'](message, state, split)
    if re.search(r'[\n；;]', raw) and message.get('source_text_complete') is not False:
        events = e['_structured_quote_events'](message, state, independent_only=True)
        if events:
            _, issue = _fb_offer_scope(message, state)
            if issue:
                return fb_fact(message, state, e, issue, warning='报价引用无法核实，未变更原单')
            if state.get('business_date') != e['_date'](message):
                return fb_fact(message, state, e, 'CROSS_DAY_NEW_QUOTE', warning='跨日引用不能在旧交易日新增报价')
            market = e['apply_events'](message, state, events)
            if market.get('processing_status') == 'ok':
                market['independent_market'] = True
            return market
        if not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                            'target_quote_id', 'target_ordinal')):
            inventory = _fb_inventory(message, state, e, raw)
            if inventory:
                return inventory
    if any(symbol in raw for symbol in ('+', '＋', '-', '－')):
        observation = fb_composite_rate(message, state, e, guard, raw)
        if observation is not None:
            return observation
    quote = _fb_new_tenor_or_reply(message, state, e, guard, raw)
    if quote is not None:
        return quote
    if state.get('inquiries') and guard('cg_non_account_reply')(raw):
        return fb_fact(message, state, e, 'NON_ACCOUNT_REPLY', ordinary_reply=True)
    if _fb_detached_followup(message, state, e, guard, raw):
        return fb_fact(message, state, e, 'TARGET_AMBIGUOUS', warning='新行情和旧询价同时存在，请指明操作对象')
    if raw and state.get('inquiries'):
        extra = fb_draft_supplement(message, state, e, guard, raw)
        if extra is not None:
            return extra
    if (not raw or message.get('source_text_complete') is False or FB_ACTION.search(raw)
            or re.search(r'如果|假如|要是|暂不|撤回|[不未没](?:要|能|可)?发|改量|改价|调量|调价|改户', raw)
            or any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))):
        return None
    if state.get('inquiries') and not message.get('reply_snapshot'):
        if re.fullmatch(r'(?:先|就)?给(?:了)?[。!！\s]*', raw):
            # 没有受事的单独动词不提供新产品、交易员或成交证据。
            return fb_fact(message, state, e, 'UNSPECIFIED_RECIPIENT', ordinary_reply=True)
        lender = _fb_lender_name(message, state, e, guard, raw)
        if lender is not None:
            return lender
    selected = fb_counter_request(message, state, e, guard, raw)
    if selected is None:
        selected = fb_offer_selection(message, state, e, guard, raw)
    if selected is not None:
        return selected
    prices = fb_quote_reply(message, state, e, guard, raw)
    if prices is None:
        prices = fb_market_terms(message, state, e, guard, raw)
    if prices is not None:
        return prices
    lines = [x.strip() for x in re.split(r'[\n；;]+', raw) if x.strip()]
    if len(lines) > 1:
        board = fb_board(message, state, e, lines)
        if board:
            return board
        if len(lines) >= 3 and sum(bool(FB_PAYEE.search(x)) for x in lines[1:]) >= 2:
            collateral = next((i for i, s in enumerate(lines[1:], 1)
                               if re.search(r'[验对兑]券|\d{6,12}\.[a-zA-Z]{2,4}(?![a-zA-Z])', s)), None)
            allocation = fb_allocation(message, state, e, guard, lines[:collateral])
            if allocation:
                if collateral is not None:
                    # 混合清单不能用券码、面额或折扣补齐分户，独立展示待核身份。
                    return fb_fact(message, state, e, 'ALLOCATION_MIXED', warning='分户与券单同发，请核对各自归属',
                                   collateral_text='\n'.join(lines[collateral:]))
                return allocation
        if not (guard('CG_NONASSERTIVE').search(raw) or guard('CG_NEW_ORDER').search(raw)):
            market = fb_offers_with_conditions(message, state, e, lines, guard)
            if market:
                return market
        if len(lines) <= 40:
            return fb_list(message, state, e, guard, lines)
        return None
    negotiation = fb_pending_rate_turn(message, state, e, guard, raw)
    if negotiation is not None:
        return negotiation
    publication = fb_independent_quote(message, state, e, guard, raw)
    if publication is not None:
        return publication
    direct = fb_direct_inquiry(message, state, e, guard, raw)
    if direct is not None:
        return direct
    summed = fb_summed_inquiry(message, state, e, guard, raw)
    if summed is not None:
        return summed
    amounts = e['_amounts'](raw)
    if len(amounts) == 2:
        resolved = fb_resolve_amount(message, state, e, guard, raw, amounts)
        if resolved is not None:
            return resolved
        return fb_distinct_amounts(message, state, e, guard, raw)
    if len(amounts) != 1 or e['_rates'](raw) or e['_source_tenors'](raw):
        return None
    # 只有数量的承接跨过了否定或流程性回复时，不能把更早的唯一反向报价当作目标。
    pending = state.get('pending_question') or {}
    asks_amount = pending.get('question_field') == 'amount_wan'
    if ((state.get('quotes') or asks_amount) and not e['_direction_from_source'](message, _fb_dir_subject(raw, message, state))
            and re.search(r'(?:来|拿|收|接)\s*[\d.]', raw)):
        last_id = state.get('last_message_id')
        latest = (state.get('sources') or {}).get(last_id) or {}
        interrupted = FB_OFFER_INTERRUPTED.search(latest.get('raw_text', ''))
        # 旧追问可能仍在快照中。只有对侧正在追问一笔有效询价，才能越过同句中的限制语。
        target = next((i for i in state.get('inquiries', []) if i['inquiry_id'] == pending.get('target_id')), None)
        blocked = pending.get('target_id') in (state.get('blocked_inquiries') or {})
        live = (asks_amount and target and target.get('status') not in ('cancelled', 'needs_clarification')
                and not blocked and pending.get('message_id') == last_id
                and pending.get('asked_by') == latest.get('message_direction') != message['message_direction']
                and latest.get('source_text_complete') is not False and guard('cg_bound_participant')(target, message))
        if not live and (interrupted or (asks_amount and blocked)):
            result = fb_fact(message, state, e, 'UNBOUND_AMOUNT',
                             [{'intent': '询价', 'fields': {'amount_wan': amounts[0]}}],
                             '未明确承接哪笔询价，请核对方向与期限')
            if asks_amount and result['state'].get('last_message_id') == message['message_id']:
                result['state']['pending_question'] = None
            return result
    if (FB_GRADE.search(raw) and re.search(r'限|以内|以上|以下|单笔|每[户家]|起|不超', raw)
            and not re.search(r'借|出|融入|融出|拿|收|要|给|成交|确认|兑券|验券|对券', raw)):
        return fb_fact(message, state, e, 'COLLATERAL_CONDITION',
                       no_amount_reason='collateral_condition', no_amount_field_empty=True)
    # 账户短称与报价数字相邻时，尾号属于账户。只显示本轮所问的要素，不替用户选择在谈单。
    match = re.match(r'^([\w（）()－-]{2,40}\d+号?)\s+(?=\d)', raw)
    if (match and re.search(r'[?？]|吗|可否|行不', raw) and guard('cg_account_shape_ok')(match[1], state)):
        sent = message['message_direction'] == 'sent'
        slot = 'our_account_raw' if sent else 'counterparty_account_raw'
        names = {i['fields'].get(slot) for i in state.get('inquiries', [])
                 if i.get('status') != 'cancelled' and (sent or i.get('counterparty_sender_id') == message['sender_id'])}
        if any(name and match[1] in name for name in names):
            row = {'intent': '询价', 'fields': {slot: match[1], 'amount_wan': amounts[0]}}
            return fb_fact(message, state, e, 'ACCOUNT_AMOUNT_QUESTION', [row], '账户已提及，具体业务待核')
    return None


def fb_offer_events(message, state, e):
    """明确的独立供给句和逐行带评级行情，不能把评级限制内的数当成库存。"""
    raw = message['raw_text']
    if (message['message_direction'] != 'received' or message.get('reply_to_message_id') or message.get('reply_reference')
            or FB_ACTION.search(raw) or re.search(r'[?？]|吗|能否|如果|不出|暂不|成交|给你|给我', raw)):
        return None
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    graded = any(FB_GRADE.search(line) for line in lines)
    if not graded and not re.search(r'出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|几|大|小)', raw):
        return None
    events = []
    for index, line in enumerate(lines):
        if index == 0 and len(lines) > 1 and not FB_TENOR.search(line) and not re.search(r'\d', line):
            continue
        grade = FB_GRADE.search(line)
        core = line[:grade.start()] if grade else line
        strip_fn = globals().get('cg_strip_broker')
        if strip_fn is None:
            from huaxia.context_guards import cg_strip_broker as strip_fn
        core_clean = strip_fn(core)
        strip_lim = globals().get('qc_strip_ticket_limits')
        if strip_lim is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
            from huaxia.quote_conditions import qc_strip_ticket_limits as strip_lim
        main_amounts = e['_amounts'](strip_lim(core_clean) if callable(strip_lim) else core_clean)
        periods, rates = e['_source_tenors'](core_clean), e['_rates'](core_clean)
        subj = _fb_dir_subject(core_clean, message, state)
        direction = e['_direction_from_source']({**message, 'raw_text': core_clean}, subj)
        if not direction or len(periods) != 1 or len(rates) != 1 or len(main_amounts) > 1:
            return None
        fields = {'funding_direction': direction, 'tenor': next(iter(periods)), 'rate_pct': rates[0]}
        if main_amounts:
            fields['amount_wan'] = main_amounts[0]
        ev = {'event_type': 'quote', 'fields': fields}
        if subj != 'sender':
            ev['direction_subject'] = subj
        events.append(ev)
    return events if 0 < len(events) <= 40 else None


def fb_annotate_quotes(result, message, state, e):
    """保留来源行的评级限制，并区分主动发布与对一笔具体询价的回复。"""
    quotes = result.get('quote_results') or []
    if (not quotes or (result.get('processing_status') not in ('ok', 'success') and not result.get('independent_market'))
            or result.get('privacy_filtered') or message.get('source_text_complete') is False):
        return
    raw = message['raw_text']
    direct = (message.get('reply_to_message_id') or message.get('reply_reference') or message.get('target_quote_id')
              or re.search(r'给你|给我|这笔|那笔|你[的们]|[?？]|改为|改成|更正', raw))
    independent = not direct and any(
        re.match(r'^\s*(?:(?:早上好|上午好|下午好|早安|早早|早)[~～，,！!。\s]*)?(?:还)?(?:借出|出借|正回购|逆回购|借|出|融入|融出)', ln)
        for ln in raw.splitlines()
    )
    if not direct and re.search(r'出(?:一点|点|一些|些|部分|少量|大额|小额|短|长|大|小|几)', raw):
        independent = True
    # 未标明发布性质且无单笔起量条件的多笔实量、实价组合，继续按可承接的多档询价展示。
    has_ticket = any(
        q.get('min_ticket_wan') is not None
        or (q.get('fields') or {}).get('min_ticket_wan') is not None
        or (q.get('fields') or {}).get('ticket_condition')
        for q in quotes
    )
    if (len(quotes) > 1 and not result.get('independent_market') and not has_ticket
            and all(q['fields'].get('amount_wan') is not None for q in quotes)
            and not FB_PUBLICATION.search(raw)):
        independent = False
    lines = [ln.strip() for ln in raw.splitlines() if FB_TENOR.search(ln) and e['_rates'](ln)]
    saved = {q['quote_id']: q for q in result['state'].get('quotes', [])}
    for index, quote in enumerate(quotes):
        fields = quote['fields']
        if result.get('independent_market') and len(quotes) == 1:
            quote['publication'] = True
            saved[quote['quote_id']]['publication'] = True
        if (independent and fields.get('funding_direction') and (fields.get('tenor') or fields.get('tenor_options'))
                and fields.get('rate_pct') is not None):
            quote['publication'] = True
            if saved.get(quote['quote_id']) is not None:
                saved[quote['quote_id']]['publication'] = True
        if len(lines) != len(quotes):
            continue
        line = lines[index]
        grade = FB_GRADE.search(line)
        if not grade or fields.get('tenor') not in e['_source_tenors'](line) or fields.get('rate_pct') not in e['_rates'](line[:grade.start()]):
            continue
        restriction = line[grade.start():].strip()
        if len(restriction) > 120 or re.search(r'[?？]|成交|更正|改量', restriction):
            continue
        for q in (quote, saved.get(quote['quote_id'])):
            if q is None:
                continue
            prior = q['fields'].get('rating_requirement_raw')
            if prior:
                if not restriction.casefold().startswith(prior.casefold()) or not FB_AMOUNT.search(restriction):
                    continue
                if q.get('independent_offer'):
                    # 展示保留本档完整评级与起量说明，匹配只用单独的评级和金额条件。
                    if not q['fields'].get('collateral_types') and q['fields'].get('ticket_condition'):
                        q['fields']['collateral_summary'] = restriction
                    continue
            q['fields']['rating_requirement_raw'] = restriction
            q.setdefault('field_sources', {})['rating_requirement_raw'] = {
                'kind': 'explicit', 'message_ids': [message['message_id']],
                'evidence_complete': message.get('source_text_complete', True)}
