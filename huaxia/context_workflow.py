"""Pure Code-node adapters for contextual Dify workflow."""
import copy
import json
import re


def _unwrap_model_json_text(raw):
    """Strip Dify 1.x / 0.15 reasoning wrappers (<details...Thinking...</details>, <think>...</think>) and markdown fences."""
    if not isinstance(raw, str):
        return raw
    s = raw.strip()
    thinking_html = (
        '<details style="color:gray;background-color: #f8f8f8;'
        'padding: 8px;border-radius: 4px;" open> '
        '<summary> Thinking... </summary>'
    )
    if s.startswith(thinking_html):
        end_idx = s.find('</details>', len(thinking_html))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_REASONING_WRAPPER')
        s = s[end_idx + len('</details>'):].strip()
    elif s.startswith('<think>'):
        end_idx = s.find('</think>', len('<think>'))
        if end_idx < 0:
            raise ValueError('INCOMPLETE_THINK_WRAPPER')
        s = s[end_idx + len('</think>'):].strip()
    s = re.sub(r'^```(?:json)?\s*|\s*```$', '', s.strip())
    return s.strip()


def _decode_event_output(raw):
    """只折叠模型重复输出的等价事件对象。数组内的重复档位、事件顺序均保留。"""
    if not isinstance(raw, str):
        return raw, False
    text = _unwrap_model_json_text(raw)
    try:
        return json.loads(text), False
    except json.JSONDecodeError as exc:
        if exc.msg != 'Extra data':
            raise

    def unique_object(pairs):
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError('DUPLICATE_EVENT_KEY')
        return obj

    decoder = json.JSONDecoder(object_pairs_hook=unique_object)
    first, pos = decoder.raw_decode(text)
    if (not isinstance(first, dict) or not isinstance(first.get('events'), list)
            or set(first) - {'events', 'collateral_items'}):
        raise ValueError('EVENT_DOCUMENT_REQUIRED')
    reference = json.dumps(first, sort_keys=True, allow_nan=False)
    while pos < len(text):
        start = re.compile(r'\s*').match(text, pos).end()
        duplicate, pos = decoder.raw_decode(text, start)
        if json.dumps(duplicate, sort_keys=True, allow_nan=False) != reference:
            raise ValueError('CONFLICTING_EVENT_DOCUMENTS')
    return first, True


def _context_security_scan(value):
    handler=globals().get('scan_prompt_input')
    if handler is None:
        from huaxia.prompt_injection import scan_prompt_input as handler
    return handler(value)


def _security_context_output(message,state,security):
    # 隔离消息仍返回明确结果，但不写入sources、报价、金额或版本。
    result={'schema_version':'context-1.0','message_id':message['message_id'],
            'conversation_id':message['conversation_id'],'version':state.get('version',0),
            'processing_status':'security_blocked','security':security,
            'source_text_complete':message.get('source_text_complete',True),
            'current_results':[],'final_results':[],'quote_results':[],
            'collateral_results':[],'business_records':[],'amendment_results':[],
            'message_analysis':{'intent':'SECURITY_BLOCKED','target_quote_id':None},
            'message_intents':['SECURITY_BLOCKED'],'changes':[],
            'issues':[{'message_id':message['message_id'],'code':'PROMPT_INPUT_BLOCKED'}]}
    return {'result_json':json.dumps(result,ensure_ascii=False,allow_nan=False),
            'state_json':json.dumps(state,ensure_ascii=False,allow_nan=False),
            'processing_status':'security_blocked',
            **{key+'_json':json.dumps(result[key],ensure_ascii=False) for key in
               ('collateral_results','quote_results','business_records','amendment_results','message_analysis')}}


def _security_prompt_output(message,state,security):
    return dict(_security_context_output(message,state,security),payload_json='',
                message_json='{}',collateral_mode='no',security_blocked='yes')


def _engine():
    if 'apply_events' in globals():
        return globals()
    from huaxia import context_engine
    return vars(context_engine)


def _context_market_events(message,engine,state=None):
    handler=globals().get('structured_quote_events')
    if handler is None:
        from huaxia.quote_conditions import structured_quote_events as handler
    return handler(message,engine,state)


def _context_collateral_candidate(message, state=None):
    handler=globals().get('cc_candidate')
    if handler is None:
        from huaxia.context_collateral import cc_candidate as handler
    return handler(message, state)


def _funding_handler(name):
    if name in globals():
        return globals()[name]
    from huaxia import funding_blocks
    return getattr(funding_blocks, name)


def _collateral_short(message, state):
    handler = globals().get('cc_short_reply')
    if handler is None:
        from huaxia.context_collateral import cc_short_reply as handler
    return handler(message, state)


def _attach_collateral(output,message,**kwargs):
    handler=globals().get('attach_collateral')
    if handler is None:
        from huaxia.context_collateral import attach_collateral as handler
    return handler(output,message,**kwargs)


def _amendment_handler(name):
    if name in globals():return globals()[name]
    from huaxia import context_amendments
    return getattr(context_amendments,name)


def _match_standard_names(output, master_data_json, message=None):
    handler = globals().get('attach_entity_matches')
    if handler is None:
        from huaxia.context_matching import attach_entity_matches as handler
    return handler(output, master_data_json, message=message)


def _context_collateral_only(candidate):
    # Complete collateral requests have their own account/tenor fields.
    return all(i['kind'] in ('COLLATERAL_REQUEST','COLLATERAL_RESULT','BOND_LIST') for i in candidate['items'])


def _structured_turn(message, state, e):
    """同一入口处理纯文本与 OCR 的可核清单，统一在安全和来源校验之后执行。"""
    if (message['message_id'] in state.get('seen_message_ids', []) or e['_privacy_filtered'](message)
            or re.match(r'^\s*\[withdraw msg\]', message['raw_text'], re.I)):
        return None, None
    text = _guard_handler('cg_strip_broker')(message['raw_text'])
    if _guard_handler('cg_is_single_term_ack')(text):
        return _funding_handler('fb_fact')(message, state, e, 'SINGLE_TERM_ACK'), None
    if (_guard_handler('CG_DEAL_DOCUMENT').search(text)
            and not re.search(r'\d|撤销|取消|作废|更正|改成|改为|确认成交|已成交|成交了|[验对兑]券', text)):
        # 转发或索取成交凭据不等于报户，尤其是以“编号”结尾的短句。
        return _funding_handler('fb_fact')(message, state, e, 'DEAL_DOCUMENT'), None
    special = _funding_handler('fb_structured_turn')(message, state, e, _guard_handler)
    if special is not None:
        separate = (special.get('message_analysis') or {}).pop('collateral_text', None)
        if separate:
            msg = dict(message, raw_text=separate)
            candidate = _context_collateral_candidate(msg)
            if candidate:
                check = globals().get('cc_checked_document')
                review = globals().get('cc_review')
                if check is None:
                    from huaxia.context_collateral import cc_checked_document as check, cc_review as review
                items, errors = check(candidate, msg)
                special['message_items'] = [review(item, errors + ['COLLATERAL_REPLY_TARGET_UNRESOLVED'])[1]
                                            for item in items if item.get('bond_items')]
        return special, None
    # 多档独立行情各带押券限制。先逐行核对完整报价，不能把所有期限当作同一张旧单的筛选条件。
    raw = message['raw_text']
    if ('\n' in raw and re.search(r'押|压|评级|对券', raw)
            and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
            and not _guard_handler('CG_NONASSERTIVE').search(raw)
            and not re.search(r'撤|改|调整|换券|成交|发单|这笔|那笔|补券', raw)):
        events = _context_market_events(message, e, state) or _funding_handler('fb_offer_events')(message, state, e)
        if events and 2 <= len(events) <= 40 and all(x['event_type'] == 'quote'
                and x['fields'].get('funding_direction') and x['fields'].get('tenor')
                and x['fields'].get('rate_pct') is not None for x in events):
            market = e['apply_events'](message, state, events)
            if market.get('processing_status') == 'ok':
                market['independent_market'] = True
                return market, None
    detail = _context_collateral_candidate(message, state)
    if (detail and not detail.get('mixed') and not any(item.get('bond_items') for item in detail['items'])
            and _context_market_events(message, e, state)):
        # “宽松对券”等库存限定词不单独生成一张送券请求。
        return None, None
    if ((detail and not detail.get('mixed') and _context_collateral_only(detail))
            or (not detail and _collateral_short(message, state))):
        special = e['apply_events'](message, state, [{'event_type': 'collateral'}])
        special.setdefault('message_analysis', {'intent': 'OTHER'})['collateral_only'] = True
    return special, detail


def _guard_handler(name):
    if name in globals():return globals()[name]
    from huaxia import context_guards
    return getattr(context_guards,name)


def _ocr_trace(text):
    handler = globals().get('ocr_normalization_trace')
    if handler is None:
        from huaxia.ocr_normalize import ocr_normalization_trace as handler
    try:
        return handler(text)
    except Exception:  # noqa: BLE001 - normalisation must never block a transcription
        return {'ocr_text_raw': text, 'ocr_text_normalized': text, 'ocr_replacements': []}


def _guard_model_events(parsed,message,state):
    """M1: deterministic post-model guards run before any model event is validated or applied."""
    if not isinstance(parsed,dict) or not isinstance(parsed.get('events'),list):
        return parsed,[]
    events,actions=_guard_handler('cg_guard_events')(parsed['events'],message,state)
    guarded=dict(parsed);guarded['events']=events
    return guarded,actions


def prepare_context(message_json, state_json='{}', history_json='[]', images_present=False, master_data_json='[]'):
    e = _engine()
    # Dify 的可选输入可能以空值传入。统一成默认空列表，非空畸形 JSON 仍交主数据校验。
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    message = json.loads(message_json)
    e['validate_message'](message)
    state = e['load_state'](state_json, message)
    security_base_state = copy.deepcopy(state)
    history = json.loads(history_json or '[]')
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')
    security = _context_security_scan({'message': message, 'state': state, 'history': history})
    if security['verdict'] == 'block':
        output = _security_context_output(message, state, security)
        return dict(output, fast='yes', image_mode='no', message_json='{}', security_base_state_json=json.dumps(security_base_state, ensure_ascii=False), history_json='[]', master_data_json='[]')
    for old in history:
        e['validate_message'](old)
        if old['conversation_id'] != message['conversation_id'] or old['source_account_id'] != message['source_account_id']:
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if e['_privacy_filtered'](old):
            continue
        if e['_date'](old) in (state['business_date'], e['_date'](message)) and e['_instant'](old) <= e['_instant'](message):
            existing = state['sources'].get(old['message_id'])
            if existing:
                if any((existing.get(k) != old.get(k) for k in ('sender_id', 'message_time', 'message_direction'))):
                    raise ValueError('SOURCE_CONTENT_CHANGED')
                original = existing.get('source_raw_text')
                if (original if original is not None else existing['raw_text']) != old['raw_text']:
                    raise ValueError('SOURCE_CONTENT_CHANGED')
            else:
                e['_record_source'](state, old)
    fast = None
    detail = None
    raw = message['raw_text'].strip()
    kind = message.get('content_type', 'text')
    has_pic_tag = bool(re.search('\\[/pic/[^\\]]+\\]', raw, re.I))
    text_fast = kind == 'text' and not (has_pic_tag and images_present)
    standalone_terms = re.fullmatch('\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿|万))\\s*[,，]?\\s*(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*', raw, re.I)
    active = [i for i in state['inquiries'] if i['status'] != 'cancelled']
    direction_question = re.fullmatch('(?:(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿元|万元|亿|万))\\s*[,，]?\\s*)?(?:你)?(出|借)(?:吗|不)[?？]?', raw, re.I)
    special = None
    is_private = e['_privacy_filtered'](message)
    proposal = None
    pure_image = bool(has_pic_tag and not re.sub(r'\[/pic/[^\]]+\]', '', raw, flags=re.I).strip())
    if text_fast and not has_pic_tag:
        special, detail = _structured_turn(message, state, e)
    nonassertive = text_fast and not is_private and _guard_handler('cg_nonassertive_instruction')(raw)
    if special is None and text_fast and (not is_private) and not (message['message_id'] in state.get('seen_message_ids', []) or message['message_id'] in state.get('message_quote_links', {})):
        # 待应答提议: a question with explicit terms on an existing inquiry changes nothing until the other side acknowledges it.
        proposal = _guard_handler('cg_detect_proposal')(message, state, e)
        if proposal and proposal.get('blocked'):
            reason = proposal['blocked']
            warning = ('提议的量价不明确、超出范围或来源不完整，请核对'
                       if reason in ('PROPOSAL_TERMS_UNCLEAR', 'NONASSERTIVE_PROPOSAL')
                       else '提议人与在谈业务或引用不一致，请核对')
            special = _funding_handler('fb_fact')(message, state, e, reason, warning=warning)
            proposal = None
        elif proposal is None and not nonassertive:
            # A question offering terms not yet established is the proposer's offer: same rules as the declarative form.
            offer_text = _guard_handler('cg_question_offer_text')(message, state, e)
            if offer_text:
                message = dict(message, source_raw_text=message.get('source_raw_text') if message.get('source_raw_text') is not None else message['raw_text'], raw_text=offer_text)
                raw = offer_text.strip()
                standalone_terms = re.fullmatch('\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿|万))\\s*[,，]?\\s*(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*', raw, re.I)
                direction_question = None
    if special is not None:
        pass
    elif nonassertive and (proposal is None or _guard_handler('CG_CONDITION').search(raw)
                         or _guard_handler('CG_NEGATED').search(raw)):
        special = e['apply_events'](message, state, [{'event_type': 'noop'}])
        proposal = None
    elif proposal is not None:
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
        fast['message_analysis'] = {'intent': 'OTHER', 'target_quote_id': None, 'candidate_quote_ids': [], 'target_resolution': 'pending_proposal', 'reply_to_message_id': message.get('reply_to_message_id'), 'pending_proposal': proposal}
        fast['amendment_results'] = []
    elif text_fast and (not is_private) and (not re.match('^\\s*\\[withdraw msg\\]', raw, re.I)):
        special = _amendment_handler('am_special')(message, state, e)
    if proposal is not None:
        pass
    elif special is not None:
        fast = special
    elif message['message_id'] in state.get('seen_message_ids', []) or message['message_id'] in state.get('message_quote_links', {}) or any((q.get('source_message_id') == message['message_id'] for q in state['quotes'])):
        fast = e['apply_events'](message, state, [])
    elif (kind in ('image', 'mixed') or has_pic_tag) and (not images_present):
        targets = [i for i in active if message.get('conversation_type') != 'group' or message['message_direction'] == 'sent' or i.get('counterparty_sender_id') in (None, message['sender_id'])]
        # 只有占位符时只冻结隐式确认，不逐笔改版本或重发历史询价。
        events = [] if pure_image else [{'event_type': 'ambiguous', 'target_id': i['inquiry_id'], 'reason': 'IMAGE_ORIGINAL_MISSING'} for i in targets]
        state = e['apply_events'](message, state, events or [{'event_type': 'noop'}])['state']
        state['issues'].append({'message_id': message['message_id'], 'code': 'IMAGE_ORIGINAL_MISSING'})
        state.setdefault('blocked_inquiries', {}).update({i['inquiry_id']: message['message_id'] for i in active if message.get('conversation_type') != 'group' or message['message_direction'] == 'sent' or i.get('counterparty_sender_id') in (None, message['sender_id'])})
        fast = e['_state_output'](state, [], message, 'needs_clarification')
        if pure_image:
            fast['message_analysis'] = {'intent': 'OTHER', 'observation_only': True, 'fact_kind': 'MISSING_IMAGE'}
    elif is_private:
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
        fast['privacy_filtered'] = True
        fast['state'].setdefault('sources', {}).get(message['message_id'], {})['privacy_filtered'] = True
    elif re.match('^\\s*\\[withdraw msg\\]', raw, re.I):
        fast = _amendment_handler('am_withdraw_quote')(message, state, e)
    elif text_fast and _guard_handler('cg_third_party_ask')(raw):
        # "上家是哪家" / "你家2.93e等哪家~": a question about a third party carries no action -> no model call, no change (cf. G8).
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('[\\w（）()\\- \\t]*?(?:等待|等(?!于|级|额|份))[ \\t]*[\\w（）()\\-]+[。！!~～]?', raw) and (not re.search('改|换|加|减|发|借|出|利率|金额|利息|期限|^\\s*\\d', raw)) and (not e['_source_tenors'](raw)) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('(?:(?:刚才|刚刚|之前|已经)?(?:说|他说|对方说)?(?:已经|已)?还[钱款]了?|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下))[。！!~～]?', raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and not e['_source_tenors'](raw) and not e['_rates'](raw)
          and e['_collateral_label'](re.sub('^(?:我|我们)?(?:押|压)?', '', raw).replace(' ', ''))):
        fast = e['apply_events'](message, state, [{'event_type': 'collateral'}])
    elif text_fast and len(active) == 1 and (len(e['_amounts'](raw)) == 1) and re.fullmatch('(?:只剩|改为|改成|减到|减至|合计|总计)\\s*\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿元|万元|亿|万)[。！!~～]?', raw, re.I) and (not raw.startswith('只剩') or message['message_direction'] == 'received'):
        fast = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': active[0]['inquiry_id'], 'fields': {'amount_wan': e['_amounts'](raw)[0]}}])
    elif text_fast and standalone_terms and (len(active) <= 1):
        values = e['_amounts'](standalone_terms[1])
        fields = {'amount_wan': values[0], 'tenor': e['_tenor'](standalone_terms[2])}
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event])
    elif text_fast and direction_question and (len(active) <= 1):
        fields = {'funding_direction': e['_direction_from_source'](message, 'sender')}
        if direction_question[1]:
            fields.update(tenor=e['_tenor'](direction_question[1]), amount_wan=e['_amounts'](direction_question[2])[0])
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event, {'event_type': 'question', 'question_field': 'acceptance'}])
    elif text_fast and re.fullmatch('(?:隔夜|O/N|ON|\\d+\\s*[dDmM天日])?\\s*(?:还有(?:吗|不)?|还出(?:吗|不)?|有吗|有不)[?？~～]?', raw, re.I):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.search('拆\\s*[一二三四五六七八九两0-9]+\\s*笔', raw) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.fullmatch('\\d+[?？]?', raw) and (not ((state.get('pending_question') or {}).get('question_field') == 'amount_wan' and (state.get('pending_question') or {}).get('target_id'))):
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (_guard_handler('cg_is_ack')(raw) or _guard_handler('cg_is_invitation')(raw)
                        or re.fullmatch('(?:早早?|谢谢|稍等)(?:[，,\\s~～!！。]*)', raw, re.I)):
        # 应答语通用口径: an acknowledgement never reaches the model; its meaning comes from the most recent content (am_finalize).
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (not state['inquiries']) and (not state['quotes']) and (not re.search('借|出|回购|隔夜|券|\\d|账户|户|利率|金额|价格|资金|整量|散量|早还|宽松', raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if fast is None and text_fast:
        try:
            events = _context_market_events(message, e, state)
            if events is None and detail and not detail.get('mixed') and _context_collateral_only(detail):
                events = [{'event_type': 'collateral'}]
            if events is None:
                handler = globals().get('context_fast_events')
                if handler is None:
                    from huaxia.context_fast_rules import context_fast_events as handler
                events = handler(message, state, e)
            if events is None and not detail:
                events = _funding_handler('fb_offer_events')(message, state, e)
            if events is not None:
                proposal = e['apply_events'](message, state, events)
                if proposal['processing_status'] == 'ok':
                    fast = proposal
        except (ValueError, TypeError, KeyError, IndexError):
            pass
    if fast:
        missing = not images_present and (kind in ('image', 'mixed') or bool(re.search('\\[/pic/[^\\]]+\\]', raw, re.I)))
        if not (fast.get('message_analysis') or {}).get('observation_only') and not fast.get('independent_market'):
            fast = _attach_collateral(fast, message, candidate=detail, images_missing=missing)
        _funding_handler('fb_annotate_quotes')(fast, message, state, e)
        fast = _amendment_handler('am_finalize')(fast, message)
        fast = _match_standard_names(fast, master_data_json, message)
    result = {k: v for k, v in fast.items() if k != 'state'} if fast else {}
    return {'fast': 'yes' if fast else 'no', 'image_mode': 'yes' if (kind in ('image', 'mixed') or (images_present and bool(re.search(r'\[/pic/[^\]]+\]', raw, re.I)))) else 'no', 'security_base_state_json': json.dumps(security_base_state, ensure_ascii=False), 'result_json': json.dumps(result, ensure_ascii=False), 'state_json': json.dumps(fast['state'] if fast else state, ensure_ascii=False), 'processing_status': result.get('processing_status', ''), 'message_json': json.dumps(message, ensure_ascii=False), 'history_json': json.dumps(history, ensure_ascii=False), 'master_data_json': master_data_json if isinstance(master_data_json, str) else json.dumps(master_data_json, ensure_ascii=False), 'collateral_results_json': json.dumps(result.get('collateral_results', []), ensure_ascii=False), 'quote_results_json': json.dumps(result.get('quote_results', []), ensure_ascii=False), 'business_records_json': json.dumps(result.get('business_records', []), ensure_ascii=False), 'amendment_results_json': json.dumps(result.get('amendment_results', []), ensure_ascii=False), 'message_analysis_json': json.dumps(result.get('message_analysis', {}), ensure_ascii=False)}


def prepare_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json=''):
    e = _engine()
    message = json.loads(message_json)
    state = json.loads(state_json)
    original_state = json.loads(security_base_state_json) if security_base_state_json else copy.deepcopy(state)
    history = json.loads(history_json or '[]')
    security = _context_security_scan({'message': message, 'state': state, 'history': history, 'ocr_output': ocr_output})
    if security['verdict'] == 'block':
        return _security_prompt_output(message, original_state, security)
    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = (
        message.get('content_type') in ('image', 'mixed')
        or bool(re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I))
    )
    if needs_ocr and (not has_ocr_text):
        return _security_prompt_output(message, original_state, {'rule_version': 'prompt-security-1.0', 'verdict': 'block', 'rule_ids': ['OCR_TRANSCRIPTION_MISSING'], 'findings': []})
    if ocr_output:
        value = _unwrap_model_json_text(ocr_output)
        doc = json.loads(value)
        transcription = doc.get('transcription')
        if not isinstance(transcription, str) or not transcription.strip():
            raise ValueError('TRANSCRIPTION_REQUIRED')
        message['source_raw_text'] = message['raw_text']
        # OCR 转录同义词归一化（只作用于 OCR 文本，聊天原文保留在 source_raw_text）；留痕原文与替换明细。
        trace = _ocr_trace(transcription)
        transcription = trace['ocr_text_normalized'] or transcription
        message['ocr_text_raw'] = trace['ocr_text_raw']
        message['ocr_text_normalized'] = trace['ocr_text_normalized']
        message['ocr_replacements'] = trace['ocr_replacements']
        message['raw_text'] = (message['raw_text'] + '\n' + transcription).strip()
        message['transcription'] = transcription
    payload = e['model_prompt_payload'](message, state, history)
    payload['business_records'] = list(_amendment_handler('am_sync')(state).values())
    payload['reference'] = {'reply_to_message_id': message.get('reply_to_message_id'), 'reply_reference': e['_message_model_view'](message).get('reply_reference')}
    raw = message['raw_text']
    collateral = bool(re.search('(?:验|兑|对|看)(?:一下|一波|看|对)?券|债券(?:代码|清单)|证券代码|券码|折扣|折算|券.*(?:通过|过了|没过)|\\b\\d{6,12}\\.[A-Za-z]{2,4}\\b', raw))
    if collateral:
        payload['collateral_context'] = state.get('collateral_records', [])[-5:]
    payload = e['_model_projection'](payload)
    return {'payload_json': json.dumps(payload, ensure_ascii=False), 'message_json': json.dumps(message, ensure_ascii=False), 'collateral_mode': 'yes' if collateral else 'no', 'security_blocked': 'no', **{key: '' for key in ('result_json', 'state_json', 'processing_status', 'collateral_results_json', 'quote_results_json', 'business_records_json', 'amendment_results_json', 'message_analysis_json')}}


def contextual_result(model_output, message_json, state_json, master_data_json='[]', security_base_state_json=''):
    message = json.loads(message_json)
    e = _engine()
    state = e['load_state'](state_json, message)
    security_base_state = json.loads(security_base_state_json) if security_base_state_json else copy.deepcopy(state)
    try:
        parsed_for_scan, repeated = _decode_event_output(model_output)
    except (ValueError, TypeError):
        parsed_for_scan, repeated = model_output, False
    security = _context_security_scan({'message': message, 'state': state, 'raw_model_output': model_output, 'model_output': parsed_for_scan})
    if security['verdict'] == 'block':
        return _security_context_output(message, security_base_state, security)
    parsed_for_scan, guard_actions = _guard_model_events(parsed_for_scan, message, state)
    if repeated:
        guard_actions.append('REPEATED_EVENT_DOCUMENT')
    proposed_events = parsed_for_scan.get('events', []) if isinstance(parsed_for_scan, dict) else []
    special, detail = _structured_turn(message, state, e)
    if special is None and isinstance(proposed_events, list) and detail is None:
        special = _funding_handler('fb_check_payment')(message, state, e, _guard_handler, proposed_events)
    if special is None:
        special = _amendment_handler('am_special')(message, state, e, model_events=proposed_events)
    if special is not None:
        if not (special.get('message_analysis') or {}).get('observation_only') and not special.get('independent_market'):
            special = _attach_collateral(special, message, candidate=detail)
        _funding_handler('fb_annotate_quotes')(special, message, state, e)
        special = _amendment_handler('am_finalize')(special, message)
        special = _match_standard_names(special, master_data_json, message)
        if guard_actions:special.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
        saved = special.pop('state')
        return {'result_json': json.dumps(special, ensure_ascii=False), 'state_json': json.dumps(saved, ensure_ascii=False), 'processing_status': special['processing_status'], 'collateral_results_json': json.dumps(special.get('collateral_results', []), ensure_ascii=False), 'quote_results_json': json.dumps(special.get('quote_results', []), ensure_ascii=False), 'business_records_json': json.dumps(special.get('business_records', []), ensure_ascii=False), 'amendment_results_json': json.dumps(special.get('amendment_results', []), ensure_ascii=False), 'message_analysis_json': json.dumps(special.get('message_analysis', {}), ensure_ascii=False)}
    structured = _context_market_events(message, e, state)
    parsed_input = {'events': structured} if structured is not None else parsed_for_scan
    output = e['finish_context'](parsed_input, message, state)
    items = parsed_for_scan.get('collateral_items') if isinstance(parsed_for_scan, dict) else None
    result = json.loads(output['result_json'])
    result['state'] = json.loads(output['state_json'])
    result = _attach_collateral(result, message, model_items=items, candidate=detail)
    _funding_handler('fb_annotate_quotes')(result, message, state, e)
    result = _amendment_handler('am_finalize')(result, message)
    result = _match_standard_names(result, master_data_json, message)
    if guard_actions:result.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
    output['state_json'] = json.dumps(result.pop('state'), ensure_ascii=False, allow_nan=False)
    output['result_json'] = json.dumps(result, ensure_ascii=False, allow_nan=False)
    output['processing_status'] = result['processing_status']
    output['collateral_results_json'] = json.dumps(result['collateral_results'], ensure_ascii=False, allow_nan=False)
    output['quote_results_json'] = json.dumps(result.get('quote_results', []), ensure_ascii=False, allow_nan=False)
    output['business_records_json'] = json.dumps(result.get('business_records', []), ensure_ascii=False, allow_nan=False)
    output['amendment_results_json'] = json.dumps(result.get('amendment_results', []), ensure_ascii=False, allow_nan=False)
    output['message_analysis_json'] = json.dumps(result.get('message_analysis', {}), ensure_ascii=False, allow_nan=False)
    return output
