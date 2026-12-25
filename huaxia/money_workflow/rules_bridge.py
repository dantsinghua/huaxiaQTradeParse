"""资金工作流规则引擎/资金块/修订/护栏桥接与单轮归约处理。"""

import copy
import hashlib
import json
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.amount_expression import AMOUNT_UNIT_PATTERN, amount_expression_spans, amount_token_view
    from huaxia.message_scope import _SCOPE_WITHDRAWN
    from huaxia.conversation_state import conversation_commit, conversation_reference_issue
    from huaxia.workflow_wire import loads_workflow_object
    from huaxia.money_workflow.compaction import (
        _MONEY_COL_HINT_RE, _build_money_entity_lookup_requests, _pack_money_output,
    )

def _finalize_money_workflow_result(result_with_state, message, security_base_state, master_data_json='[]', *, fast_path=True):
    """在同一节点按顺序确定归属、核验主数据、同步成交、生成两种业务视图。"""
    if not isinstance(result_with_state, dict) or result_with_state.get('processing_status') == 'security_blocked':
        return result_with_state

    if message.get('business_ranges'):
        result_with_state.setdefault('message_analysis', {})['business_ranges'] = message['business_ranges']
    if 'project_money_workflow_rows' in globals():
        reconcile_fn = globals()['reconcile_money_target']
        snapshot_type = globals()['_MoneyMasterSnapshot']
        enrich_fn = globals()['enrich_repo_result_with_fuzzy_entities']
        project_fn = globals()['project_money_workflow_rows']
        sync_deals_fn = globals()['sync_repo_deals']
        pledge_fn = globals()['supplement_pledge_list']
    else:
        from huaxia.repo_parser.fuzzy_enrichment import (
            _MoneyMasterSnapshot as snapshot_type, enrich_repo_result_with_fuzzy_entities as enrich_fn,
        )
        from huaxia.repo_parser.money_rows import project_money_workflow_rows as project_fn
        from huaxia.repo_parser.rules import supplement_pledge_list as pledge_fn, sync_repo_deals as sync_deals_fn
        from huaxia.repo_parser.targets import reconcile_money_target as reconcile_fn
    if isinstance(security_base_state, dict):
        result_with_state = reconcile_fn(message, security_base_state, result_with_state)
        result_with_state['targets_reconciled'] = True
    try:
        master = json.loads(master_data_json) if isinstance(master_data_json, str) else master_data_json
    except (ValueError, TypeError):
        # 标准名称校验统一记录 MASTER_DATA_INVALID，失效快照不得用来修改询价。
        master = None
    resolved = {}
    # 空命中列表表示已取数。没有该字段的旧版名称目录只参与标准名核对；若 state 已有跨轮持久化实体则恢复。
    if isinstance(master, dict) and isinstance(master.get('fuzzy_matches'), list):
        result_with_state, resolved = enrich_fn(
            result_with_state, message=message, fuzzy_service=snapshot_type(master, message),
            previous_collaterals=(security_base_state or {}).get('collateral_records'),
        )
    elif isinstance(result_with_state.get('state'), dict) and result_with_state['state'].get('resolved_entities'):
        resolved = snapshot_type.resolve_persisted(result_with_state, message)
    st = result_with_state.get('state')
    if isinstance(st, dict):
        prev_deals = copy.deepcopy((security_base_state or {}).get('deals') or []) if isinstance(security_base_state, dict) else []
        prev_deal_seq = int((security_base_state or {}).get('deal_seq') or 0) if isinstance(security_base_state, dict) else 0
        deal_rule = message.get('deal_condition_rule') if isinstance(message, dict) else None
        sync_deals_fn(
            st,
            result_with_state,
            message,
            prev_deals=prev_deals,
            prev_deal_seq=prev_deal_seq,
            deal_condition_rule=deal_rule,
        )
        if result_with_state.get('deal_results'):
            # 口头确认本身也可以被送券或撤成交引用。保留被确认的询价及成交原号。
            business = {i['inquiry_id']: i.get('business_quote_id') for i in st.get('inquiries') or []}
            links = st.setdefault('message_quote_links', {}).setdefault(message['message_id'], [])
            for deal in result_with_state['deal_results']:
                qid = business.get(deal.get('inquiry_id'))
                iid = deal.get('inquiry_id')
                closed = [d for d in st.get('deals') or [] if d.get('inquiry_id') == iid and d.get('status') == 'confirmed']
                filled = round(sum(d['fields'].get('amount_wan') or 0 for d in closed), 8)
                for collection in (st.get('inquiries'), result_with_state.get('current_results'), result_with_state.get('final_results')):
                    for item in collection or []:
                        if item.get('inquiry_id') == iid:
                            original = item['fields'].get('amount_wan')
                            item.update(filled_amount_wan=filled, remaining_amount_wan=(
                                round(original - filled, 8) if original is not None else None))
                if qid and qid not in links:
                    links.append(qid)
                if deal.get('status') != 'confirmed' or deal.get('source_message_id') != message['message_id']:
                    continue
                siblings = [d for d in st.get('deals') or [] if d.get('inquiry_id') == deal.get('inquiry_id')]
                if len(siblings) != 1:
                    continue
                for collection in (st.get('collateral_records'), result_with_state.get('collateral_results')):
                    for doc in collection or []:
                        if (doc.get('inquiry_id') == deal.get('inquiry_id') and not doc.get('deal_id')
                                and doc.get('status') not in ('withdrawn', 'cancelled') and not doc.get('issues')):
                            doc.update(deal_id=deal['deal_id'], deal_version=deal['version'])
        result_with_state['deals_synced'] = True
        if result_with_state.pop('_supplement_pledge', False) and not result_with_state.get('deal_results'):
            pledge_fn(st, result_with_state, message)

    # 收敛原展示层遗留的押券类型提示抽取，避免宿主 UI 再跑私有正则
    raw_txt = str((message or {}).get('raw_text') or '').strip()
    if raw_txt:
        col_hints = _MONEY_COL_HINT_RE.findall(raw_txt)
        if col_hints:
            result_with_state.setdefault('message_analysis', {})['collateral_type_hints'] = list(dict.fromkeys(col_hints))

    if message.get('ocr_status') == 'ok' and message.get('ocr_text_normalized'):
        ma = result_with_state.setdefault('message_analysis', {})
        ma['ocr_text_raw'] = message.get('ocr_text_raw') or ''
        ma['ocr_text_normalized'] = message.get('ocr_text_normalized') or ''
        ma['transcription'] = message.get('transcription') or ma['ocr_text_normalized']
    elif message.get('ocr_status') == 'failed':
        ocr_issue = {'message_id': str(message.get('message_id', '')), 'code': 'OCR_FAILED'}
        if ocr_issue not in result_with_state.setdefault('issues', []):
            result_with_state['issues'].append(ocr_issue)
        if isinstance(st, dict) and ocr_issue not in st.setdefault('issues', []):
            st['issues'].append(ocr_issue)
        result_with_state['processing_status'] = 'needs_clarification'

    # 观察、验券和目标不唯一的路径不会提交新业务，展示副本仍使用原登记。禁止借此解除待核。
    if isinstance(st, dict) and st.get('business_quotes'):
        link = _amendment_handler('am_link_inquiry_views')
        for name in ('current_results', 'final_results'):
            link(result_with_state.get(name), st['business_quotes'])
    if isinstance(st, dict) and st.get('last_message_id') == message.get('message_id'):
        conversation_commit(st, message, result_with_state, 'money', before=security_base_state)
    result_with_state = _match_standard_names(result_with_state, master_data_json, message)
    result_with_state['entity_lookup_requests'] = _build_money_entity_lookup_requests(result_with_state, message)
    project_fn(message, result_with_state, es_resolved=resolved, fast_path=fast_path)
    return result_with_state


def _engine():
    # 读状态的提示节点也需要同一份内核。用所有节点都会读的状态函数判断内联环境，
    # 避免把仅供预处理和合并的提交函数及整条分笔链带入只读提示节点。
    if '_state_output' in globals():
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


def _volume_change_notice(text):
    """只通知加减量、尚未报数。其他要素或追问留给原解析路径。"""
    if not _guard_handler('cg_no_numeric_volume_change')({'raw_text': text}):
        return False
    rest = _guard_handler('CG_VOLUME_CHANGE').sub(' ', text)
    rest = re.sub(r'我方|本方|我们|我|这边|这笔|老板|老师|准备|打算|计划|稍等|稍候|等会儿?|等下|'
                  r'等一等|等一下|等等|一会儿?|待会儿?|稍后|晚点|一下|请|先|再|要|想|了|哈', '', rest)
    return not re.search(r'[^\s,，。.!！~～、]', rest)


def _verification_ack_without_target(message, state):
    """先区分验券话题与明确结果，再用现有券单归属规则核实是否只有一只可答的券。"""
    if message.get('reply_snapshot') is not None or not _guard_handler('cg_unbound_verification_ack')(message, {}):
        return False
    records = state.get('collateral_records') or []
    if not records:
        return True
    select = globals().get('cc_select_parent')
    if select is None:
        from huaxia.context_collateral import cc_select_parent as select
    parent, _ = select(records, message, {'kind': 'COLLATERAL_RESULT', 'short_scope': 'one', 'bond_items': []},
                       state=state)
    return not parent or len(parent.get('bond_items') or []) != 1


def _money_needs_historical_reference(text, message, state, e):
    """历史指令须能指向真实发生的原消息，否则也不能误改当日焦点。"""
    # “昨天那笔不改，今天另借”只对本日有动作。先排除否定和维持原状的分句。
    if not re.search(r'昨天|昨日|前天|前日|上一?个?交易日', text):
        return False
    text = ' '.join(_guard_handler('cg_action_clauses')(text))
    if not re.search(r'昨天|昨日(?!中债)|前天|前日|上一?个?交易日', text):
        return False
    if not re.search(r'改|更正|写错|调(?:整|到|为|量)|换(?:户|成|为)|撤|取消|作废|成交|(?i:\bdone\b)'
                     r'|(?:增|加|减|降|涨|多发|少发|上浮|下浮|调高|调低)\s*(?:少|加)?\s*\d'
                     r'|[+＋\-－]\s*\d+(?:\.\d+)?\s*(?i:bp|kw?|亿|万|元|w|e)', text):
        return False
    ref, _, error = _amendment_handler('am_reference')(message)
    if error or not ref or (state.get('business_date') or '') >= e['_date'](message):
        return True
    # 已归档原文时，仍可由本会话保留的业务链接核对引用。
    return not (ref in (state.get('sources') or {}) or (state.get('message_quote_links') or {}).get(ref)
                or any(ref in (doc.get('source_message_ids') or []) for doc in state.get('collateral_records') or ()))


def _structured_turn(message, state, e):
    """同一入口处理纯文本与 OCR 的可核清单，统一在安全和来源校验之后执行。"""
    if (message['message_id'] in state.get('seen_message_ids', []) or e['_privacy_filtered'](message)
            or re.match(r'^\s*\[withdraw msg\]', message['raw_text'], re.I)):
        return None, None
    text = _guard_handler('cg_strip_broker')(message['raw_text'])
    # 期限数字与单位被换行或制表符隔开时，不能将相邻栏或下一条报价拼成期限。
    if e['_broken_tenor'](text):
        return _funding_handler('fb_fact')(
            message, state, e, 'TENOR_INVALID', warning='期限数字与单位分行或分栏，请核对',
        ), None
    if _money_needs_historical_reference(text, message, state, e):
        return _funding_handler('fb_fact')(
            message, state, e, 'HISTORICAL_REFERENCE_REQUIRED',
            warning='跨日修改请引用原消息，当前未变更任何单据',
        ), None
    if re.search(r'[\n；;。]', text) and re.search(r'通过|没过|可押|打折|折扣|过了', text):
        detail = _context_collateral_candidate(message, state)
        if detail and detail.get('mixed') and any(i['kind'] == 'COLLATERAL_RESULT' for i in detail['items']):
            lines = [line.strip() for line in re.split(r'[\n；;。]', text)
                     if e['_source_tenors'](line) and e['_direction_from_source'](dict(message, raw_text=line), 'sender')]
            if len(lines) == 1:
                # 旧券单的引用只属于回复片段，独立行情不能继承它的资金要素。
                fragment = dict(message, raw_text=lines[0], source_raw_text=message.get('source_raw_text', message['raw_text']))
                for key in ('reply_to_message_id', 'reply_reference', 'reply_snapshot'):
                    fragment.pop(key, None)
                quote = _funding_handler('_fb_new_tenor_or_reply')(fragment, state, e, _guard_handler, lines[0])
                if quote and quote.get('independent_market') and quote.get('quote_results'):
                    e['_record_source'](quote['state'], message)
                    return quote, detail
    if _verification_ack_without_target(message, state):
        return _funding_handler('fb_fact')(message, state, e, 'COLLATERAL_ACK', ordinary_reply=True), None
    if (_volume_change_notice(text) and message.get('source_text_complete') is not False
            and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'reply_snapshot',
                                                'target_quote_id', 'target_ordinal'))):
        return _funding_handler('fb_fact')(message, state, e, 'VOLUME_CHANGE_NOTICE', ordinary_reply=True), None
    if _guard_handler('cg_is_single_term_ack')(text):
        return _funding_handler('fb_fact')(message, state, e, 'SINGLE_TERM_ACK'), None
    # 单期限消息中的非法金额已经占有该数字。即使没有方向或问号也以金额错误为准，
    # 不能让模型再补成合法本金或当作利率。含多段行情或押券要素时交原来的分段校验。
    if (len(text) <= 160 and not re.search(r'[\n;；]|验券|押券|面额|折扣|票面|约定号|期限改',text)
            and re.search(r'[万亿元ＫＷＥkwe]',text,re.I) and len(e['_source_tenors'](text)) == 1):
        amounts, invalid = amount_expression_spans(text)
        if not amounts and len(invalid) == 1:
            a, b = invalid[0]
            if re.search(AMOUNT_UNIT_PATTERN,amount_token_view(text[a:b]),re.I):
                return _funding_handler('fb_fact')(
                    message, state, e, 'AMOUNT_WAN_NOT_IN_SOURCE',
                    warning='金额不满足最低单位或格式不完整，请核实金额后重新报价',
                ), None
    if state.get('deals') and re.search(r'改|调|更正|加|减', text):
        trade = _amendment_handler('am_deal_amount')(message, state, e)
        if trade is not None:
            return trade, None
    if _amendment_handler('am_explicit_proposal_acceptance')(message, state):
        return e['apply_events'](message, state, [{'event_type': 'ack'}]), None
    if state.get('quotes') and re.search(r'改|调整|调至', text):
        changed = _amendment_handler('am_current_offer_change')(message, state, e)
        if changed is not None:
            return changed, None
    if state.get('quotes') and re.search(r'[押压]', text) and not re.search(r'撤|改|换|调|[?？]|如果|要是|[没不]', text):
        # 只给出承接金额和押品时也须在本轮完整原档中间核验适用性。
        if re.fullmatch(r'(?:我(?:方|们)?)?(?:要|来|拿|接|收|给我)\s*[\d.+＋kwWeE亿元万\s]+[，, ]*[押压][A-Za-z+＋\-\u4e00-\u9fff]+[。！!]*', text, re.I):
            return e['apply_events'](message, state, [{'event_type': 'noop'}]), None
    if state.get('quotes') and re.search(r'撤|取消|停报|作废|不报|收回|withdraw', text, re.I):
        withdraw = globals().get('withdraw_funding_offer')
        if withdraw is None:
            from huaxia.repo_parser.targets import withdraw_funding_offer as withdraw
        withdrawn = withdraw(message, state)
        if withdrawn is not None:
            return withdrawn, None
    if (len(state.get('inquiries') or []) > 1 and state.get('business_date') == e['_date'](message)
            and _guard_handler('cg_negotiated_focus')(message, state)):
        # 仍交由应答、自确认和归属校验决定成交，不依靠模型指定最后一笔。
        return e['apply_events'](message, state, [{'event_type': 'noop'}]), None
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
    # 业务输入保留在 sources。模型对同一笔金额冲突的自然语言描述不作为持久状态键。
    if any(isinstance(x, dict) and x.get('event_type') == 'ambiguous' for x in events):
        raw = message.get('raw_text') or ''
        engine = _engine()
        active = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled']
        opened = [x for x in events if isinstance(x, dict) and x.get('event_type') == 'open']
        if (len(active) + len(opened) == 1 and message.get('source_text_complete') is not False
                and len(set(engine['_amounts'](raw))) > 1 and len(engine['_source_tenors'](raw)) <= 1
                and len(set(engine['_rates'](raw))) <= 1):
            for event in events:
                if not isinstance(event, dict) or event.get('event_type') != 'ambiguous':
                    continue
                reason = event.get('reason')
                if (isinstance(reason, str) and not re.fullmatch(r'[A-Z][A-Z_0-9]*(?::\d+)?', reason)
                        and reason not in raw and re.search(r'金额|数量|本金|amount|volume', reason, re.I)
                        and not re.search(r'利率|价格|账户|户名|方向|期限|交易员|多笔|撤|取消|风险|清算|'
                                          r'rate|account|direction|tenor|trader|cancel|risk', reason, re.I)):
                    event['reason'] = 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'
    guarded=dict(parsed);guarded['events']=events
    return guarded,actions


def _money_ignored_source(engine, state, message, reason):
    """只保留原文摘要用于校验历史，防止旧资讯以后被当成报价依据。"""
    engine['_record_source'](state, message, bind_peer=False)
    item = state['sources'][message['message_id']]
    original = item.pop('source_raw_text', None)
    if reason == 'WITHDRAWN_COPY' and message.get('withdrawn_message_id'):
        item['withdrawn_message_id'] = message['withdrawn_message_id']
    item.update(raw_text='', ignored_reason=reason,
                _raw_text_sha256=hashlib.sha256(str(original or '').encode('utf-8')).hexdigest())


def _money_ignored(message, state, reason, *, withdrawal_ref=None):
    engine = _engine()
    mid = message['message_id']
    status = 'ok'
    prior = state.get('sources', {}).get(mid) or {}
    withdrawn = False
    seen = mid in state['seen_message_ids'] or mid in state.get('message_quote_links', {})
    if withdrawal_ref and not seen and state.get('collateral_records'):
        # 只有 pre 已校验日期、会话和来源的原消息号可执行撤回，副本正文不送回业务解析。
        records = state['collateral_records']
        previous = [r for r in records if r.get('withdrawn_message_id') == mid]
        targets = [r for r in records if withdrawal_ref in (r.get('source_message_ids') or [])]
        if previous:
            # 撤回消息离开短期去重窗口后，也不能重用这个编号去撤另一张清单。
            if any(r.get('withdrawn_source_message_id') != withdrawal_ref
                   or r.get('request_sender_id') != message['sender_id']
                   or r.get('request_direction') != message['message_direction'] for r in previous):
                reason = 'REFERENCE_ID_CONFLICT'
            else:
                seen = True
        elif targets:
            withdraw = globals().get('cc_withdraw')
            if withdraw is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
                from huaxia.context_collateral import cc_withdraw as withdraw
            if withdraw is None:
                reason = 'REFERENCE_UNRESOLVED'
            elif (any(mid in (r.get('source_message_ids') or []) for r in records)
                    or len(targets) > 1 and (message.get('target_record_id') or message.get('collateral_record_id'))):
                reason = 'REFERENCE_TARGET_CONFLICT'
            elif (engine['_privacy_filtered'](message) or state.get('last_message_time')
                    and engine['_instant'](message) < engine['_instant']({'message_time': state['last_message_time']})):
                reason = 'REFERENCE_UNRESOLVED'
            else:
                handled, issues = withdraw(records, dict(message, reply_to_message_id=withdrawal_ref))
                withdrawn = handled and not issues
                if not withdrawn:
                    reason = 'REFERENCE_TARGET_CONFLICT'
    rejected = reason.startswith('REFERENCE_')
    if rejected:
        # 拒收事实仅写本轮诊断。保留此前的待答、身份、会话游标和空态的原始形状。
        status = 'needs_clarification'
    elif seen:
        original = message.get('source_raw_text') or ''
        snapshot = (hashlib.sha256(json.dumps(message['reply_snapshot'], ensure_ascii=False, sort_keys=True).encode()).hexdigest()
                    if message.get('reply_snapshot') else None)
        same = (prior.get('_raw_text_sha256') == hashlib.sha256(original.encode('utf-8')).hexdigest()
                and all(prior.get(k) == message.get(k) for k in ('sender_id', 'message_time', 'message_direction'))
                and (reason != 'WITHDRAWN_COPY' or prior.get('snapshot_digest') == snapshot
                     and all(prior.get(k) == message.get(k) for k in (
                    'withdrawn_message_id', 'reply_to_message_id', 'reply_reference', 'target_record_id',
                    'collateral_record_id', 'list_revision'))))
        status = 'duplicate' if same or not prior else 'needs_clarification'
    else:
        _money_ignored_source(engine, state, message, reason)
        state['version'] += 1
        state['last_message_id'] = mid
        if not state.get('last_message_time') or engine['_instant'](message) >= engine['_instant']({'message_time': state['last_message_time']}):
            state['last_message_time'] = message['message_time']
        state['seen_message_ids'] = (state['seen_message_ids'] + [mid])[-200:]
        state['pending_question'] = None
        state['last_content'] = {'kind': 'other', 'message_id': mid}
        state['ack_proposals'] = []
        for key, source in list(state['sources'].items()):
            if source.get('ignored_reason') and key not in state['seen_message_ids']:
                del state['sources'][key]
    out = engine['_state_output'](state, [], message, status)
    for group in ('current_results', 'final_results'):
        _amendment_handler('am_link_inquiry_views')(out.get(group), state.get('business_quotes') or {})
    out.update(message_analysis={'intent': 'OTHER', 'observation_only': True, 'ignored_reason': reason,
                                  'target_quote_id': None, 'candidate_quote_ids': [], 'target_resolution': reason,
                                 'money_effect_blocked': True, 'primary_intent_cn': '已忽略'},
               business_rows=[], money_rows=[], message_intents=[], entity_lookup_requests=[],
               targets_reconciled=True, deals_synced=True, business_records=[], deal_results=[],
               collateral_results=[], quote_results=[], amendment_results=[], message_items=[],
               issues=([{'code': reason if rejected else 'MESSAGE_ID_CONTENT_CONFLICT', 'message_id': mid}]
                       if status == 'needs_clarification' else []))
    if withdrawn:
        state['sources'][mid]['collateral_only'] = True
        out['collateral_results'] = copy.deepcopy(state['collateral_records'])
        out['message_analysis'].pop('ignored_reason', None)
        out['message_analysis'].update(collateral_only=True, target_resolution='collateral_withdrawal',
                                       primary_intent_cn='撤回送券')
    if rejected:
        out['message_analysis']['target_warning'] = '引用或参与方身份不一致，未修改业务记录'
        out['business_records'] = list((state.get('business_quotes') or {}).values())
        warning = out['message_analysis']['target_warning']
        out['message_analysis']['fact_warning'] = warning
        project = globals().get('project_money_workflow_rows')
        if project is None and not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
            from huaxia.repo_parser.money_rows import project_money_workflow_rows as project
        if callable(project):
            # 只投影本轮风险。投影内部清理的空缓存不能改变拒收前态。
            out['state'] = dict(state)
            project(message, out, es_resolved={}, fast_path=True,
                    prior_review_flags=[dict(source='repo-rules', code=reason, reason=warning, target_ref=mid)])
            out['state'] = state
    return _pack_money_output(out)


_CW_PURE_FACE_RE = re.compile(r'^(?:\s*\[/face/(?:\[[^\]]*\]|[^\[\]])*\]\s*)+$', re.I)

_CW_NOOP_FORBID_RE = re.compile(
    r'借|出|融|回购|隔夜|券|债|押|压|户|账户|产品|计划|专户|信托|银行|证券|基金|理财|'
    r'利率|价格|价|金额|本金|期限|天数|改|换|加|减|调|撤|取消|作废|更正|成交|done|tkn|gvn|'
    r'点|要|拿|收|给|发|拆|清|结|交割|单笔|整量|散量|起量|打折|折算|评级|AAA|AA',
    re.I,
)

_CW_WAIT_NOOP_RE = re.compile(
    r'^(?:稍等(?:[，,\s]*(?:马上|一下|片刻|一会|一会儿))?|等等|等一下|等下|等会|等会儿|马上(?:好|来)?)[~～，,。!！\s]*$'
)

_CW_CHITCHAT_NOOP_RE = re.compile(
    r'^(?:'
    r'好[的滴嘞哒]?[，,\s]*(?:我|我们)?(?:去)?(?:看|查|核实)(?:一下|下|看)?'
    r'|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下|看)'
    r'|我?来了|在[的吗嘛]|哈+|呵+|嘻+|巧[哦啊呀呢]|留痕|咋样|怎么样|怎么说|咋说|看看我|我先蹲蹲|这还贵|哦+太贵了(?:hh)?'
    r')[~～，,。!！?？\s]*$',
    re.I,
)

_CW_QUESTION_FORBID_RE = re.compile(
    r'押|压|券|债|评级|AAA|AA|存单|打折|折算|改|换|加|减|调|撤|取消|作废|更正|'
    r'成交|done|tkn|gvn|(?<!便宜)(?<!便宜一)点|拿|收|给|另|再|拆|清算|结算|交割|单笔|起量|哪家|上家|下家|谁家',
    re.I,
)

_CW_GREET_PREFIX_RE = re.compile(
    r'^(?:(?:嗯+|恩+|好[的滴嘞]?|(?<![A-Za-z0-9])(?:ok+(?:de|la|ay|a)?|hao(?:de|d|le|da|ba|ya)?|ouke|'
    r'xing(?:de|ba)?|keyi(?:de)?|shoudao|meiwenti|enen|1{1,6})(?![A-Za-z0-9])|'
    r'老板|老师|朋友|姐|哥|那|请问|问下|问一下)(?:[,，](?!\d)|[!！~\s])+)+',
    re.I,
)

_CW_ASK_ACCOUNT_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:要)?(?:怎么|咋)\s*发'
    r'|(?:要)?发(?:给|到)?\s*(?:哪里|哪儿|哪|哪个(?:对手|对方|本方|我方)?(?:户|账户|产品户?)|谁家?)'
    r'|(?:对手|对方|本方|我方)(?:的)?(?:户|账户|产品户?)(?:是)?(?:哪个|哪家|什么)'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)

_CW_ASK_AMOUNT_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:你|你们|贵方|贵司)?\s*(?:要|借|出|需要)?\s*(?:多少(?:万|亿|量)?|几(?:万|亿))'
    r'|(?:金额|本金|量|数量)(?:是)?多少(?:万|亿)?'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)

_CW_ASK_RATE_RE = re.compile(
    r'^(?:(?:这笔|本笔|那笔|这个)\s*)?(?:'
    r'(?:你|你们|贵方|贵司)?\s*(?:啥|什么|多少)\s*(?:年化?利率|利率|价格|价钱|价位|报价|价)(?:了)?(?:\s*在?(?:借|出))?'
    r'|(?:年化?利率|利率|价格|价钱|价位|报价|价)\s*(?:是)?(?:多少|啥|什么)(?:了)?'
    r'|(?:能|可以)?便宜(?:点|一点)(?:吗|不|么)?'
    r'|(?:能|可以)?便宜(?:吗|不|么)'
    r'|(?:能|可以)?便宜(?=(?:哇|呀|啊|呢|哦|哈|吧)?[?？])'
    r')(?:哇|呀|啊|呢|哦|哈|吧)?[?？~～!！。]*$'
)

_CW_PRESENCE_1_LEAD_RE = re.compile(
    r'^1{1,6}(?=(?:[,，](?!\d)|[、。！!？?~～]+|[\s]+(?=[\u4e00-\u9fff])))\s*(?:(?:[,，](?!\d)|[、。！!？?~～\s])+)'
)

_CW_PRESENCE_1_TRAIL_RE = re.compile(
    r'(?:(?<!\d)[，,]+|[、。！!？?~～]+|\s+)1{1,6}\s*[!！?？。.~～]*$'
)


def _strip_money_presence_1(raw):
    """在顶层意图判定前剥离句首/句尾在位数字 1{1,6}（如 '11，稍等'、'我看下，11'、'11，怎么发？'）。"""
    s = (raw or '').strip()
    changed = False
    m = _CW_PRESENCE_1_LEAD_RE.match(s)
    if m:
        s = s[m.end():].strip()
        changed = True
    m2 = _CW_PRESENCE_1_TRAIL_RE.search(s)
    if m2 and not re.search(r'(?:借|出|收|改|到|为|成|至|利率|价格?|金额|万|亿|k|w|[+\-])\s*$', s[:m2.start()], re.I):
        s = s[:m2.start()].strip(' \t，,、。！!？?~～')
        changed = True
    return s, changed


def _money_fast_chitchat_noop(raw, message, state, active, e):
    """保守直出无业务含义的过程语与寒暄（不吞应答、不吞追问回答、不碰含业务词句）。"""
    if not raw or len(raw) > 24 or '\n' in raw:
        return False
    if any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal', 'reply_snapshot')):
        return False
    clean, had_presence_1 = _strip_money_presence_1(raw)
    if not clean:
        return False
    last = state.get('last_content') or {}
    if last.get('kind') in ('deal_intent', 'proposal'):
        if not (had_presence_1 and (_CW_WAIT_NOOP_RE.fullmatch(clean) or _CW_CHITCHAT_NOOP_RE.fullmatch(clean))):
            return False
    if last.get('kind') == 'modification':
        # 唯一目标的明确修改已落账，接着的过程语不能再确认、重做或改写它。
        previous = (state.get('amendment_messages') or {}).get(last.get('message_id')) or {}
        applied = previous.get('amendment_results') or []
        if (len(applied) != 1 or applied[0].get('processing_status') != 'applied'
                or applied[0].get('quote_id') != last.get('quote_id') or state.get('pending_question')):
            if not (had_presence_1 and (_CW_WAIT_NOOP_RE.fullmatch(clean) or _CW_CHITCHAT_NOOP_RE.fullmatch(clean))):
                return False
    if (_guard_handler('CG_NUMERIC').search(clean) or _CW_NOOP_FORBID_RE.search(clean)
            or e['_amounts'](clean) or e['_rates'](clean) or e['_source_tenors'](clean)):
        return False
    if any(name in clean for name in _guard_handler('cg_known_accounts')(state)):
        return False
    pending = state.get('pending_question') or {}
    if _CW_WAIT_NOOP_RE.fullmatch(clean):
        return pending.get('question_field') != 'acceptance'
    if pending:
        if active or pending.get('target_id') is not None or clean.startswith('好'):
            return False
    return bool(_CW_CHITCHAT_NOOP_RE.fullmatch(clean))


def _money_fast_single_question(raw, message, state, active, e):
    """纯单一要素追问直出 question 事件（不改任何业务字段；目标或槽位有歧义时交回模型）。"""
    if not raw or len(raw) > 32 or '\n' in raw or len(active) > 1:
        return None
    if any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal', 'reply_snapshot')):
        return None
    clean, _ = _strip_money_presence_1(raw)
    if not clean:
        return None
    if (_guard_handler('CG_NUMERIC').search(clean) or _CW_QUESTION_FORBID_RE.search(clean)
            or e['_amounts'](clean) or e['_rates'](clean) or e['_source_tenors'](clean)):
        return None
    if any(name in clean for name in _guard_handler('cg_known_accounts')(state)):
        return None
    topics = {m.lastgroup for m in _guard_handler('CG_FIELD').finditer(clean)}
    q = _CW_GREET_PREFIX_RE.sub('', clean).strip()
    if not q:
        return None
    target = active[0] if len(active) == 1 else None
    if topics <= {'account'} and _CW_ASK_ACCOUNT_RE.fullmatch(q):
        if target is None:
            return None
        if re.search(r'对手|对方|你方|贵方', q):
            slot = 'counterparty_account_raw' if message.get('message_direction') == 'sent' else 'our_account_raw'
        elif re.search(r'本方|我方', q):
            slot = 'our_account_raw' if message.get('message_direction') == 'sent' else 'counterparty_account_raw'
        else:
            fdir = (target.get('fields') or {}).get('funding_direction')
            slot = _guard_handler('cg_lender_slot')(fdir)
            if not slot:
                return None
        return [{'event_type': 'question', 'question_field': slot, 'target_id': target['inquiry_id']}]
    if topics <= {'rate'} and '利率债' not in raw and _CW_ASK_RATE_RE.fullmatch(q):
        ev = {'event_type': 'question', 'question_field': 'rate_pct'}
        if target is not None:
            ev['target_id'] = target['inquiry_id']
        return [ev]
    if topics <= {'amount'} and _CW_ASK_AMOUNT_RE.fullmatch(q):
        bare_how_much = not re.search(r'要|借|出|需要|万|亿|量|金额|本金|数量', q)
        q_field = 'amount_wan'
        if bare_how_much:
            if target is None:
                return None
            tf = target.get('fields') or {}
            has_amt = tf.get('amount_wan') is not None
            has_rate = tf.get('rate_pct') is not None
            if has_amt and has_rate:
                return None
            if has_amt and not has_rate:
                q_field = 'rate_pct'
            else:
                prev_mid = state.get('last_message_id')
                prev_raw = ((state.get('sources') or {}).get(prev_mid) or {}).get('raw_text') or ''
                if re.search(r'便宜|优惠|降|利率|价格|价|bp', prev_raw, re.I):
                    return None
        ev = {'event_type': 'question', 'question_field': q_field}
        if target is not None:
            ev['target_id'] = target['inquiry_id']
        return [ev]
    return None


def _money_turn_day(message, state, history, e):
    """宿主只提供物理候选。明确原单操作才选历史日，独立新报始终在当日。"""
    old = state.pop('_reference_state', None)
    old_history = state.pop('_reference_history', None) or []
    reason = state.pop('_reference_error', None)
    mid, _, issue = _amendment_handler('am_reference')(message)
    issue = issue or conversation_reference_issue(message) or reason
    if issue:
        return state, history, issue
    origin = old if old is not None else state
    if e['_money_private_conflict'](message, state, mid) or (
            old is not None and e['_money_private_conflict'](message, old, mid)):
        return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
    if old is not None and (not isinstance(old, dict) or not mid or message.get('conversation_type') == 'group'
            or not isinstance(old_history, list) or not isinstance(old.get('business_date'), str)
            or old['business_date'] >= e['_date'](message)
            or any(old.get(k) != message[k] for k in ('conversation_id', 'source_account_id'))):
        return state, history, 'REFERENCE_SCOPE_MISMATCH'
    src = (origin.get('sources') or {}).get(mid)
    linked = (origin.get('message_quote_links') or {}).get(mid) or []
    collateral = any(mid in (doc.get('source_message_ids') or []) for doc in origin.get('collateral_records') or [])
    if src:
        check = globals().get('_reference_ids')
        if check is None:
            from huaxia.repo_parser.targets import _reference_ids as check
        _, problem = check(message, origin)
        if problem:
            return state, history, problem
    elif collateral:
        # 来源离开短期窗口后，原号仍能逐表核实。券单没有逐条原文和时间，不能采信附带的快照。
        for detail in (message.get('reply_reference') or {}, message.get('reply_snapshot') or {}):
            if any(detail.get(k) for k in ('raw_text', 'text', 'source_raw_text', 'message_time')):
                return state, history, 'REFERENCE_UNRESOLVED'
            if not (detail.get('sender_id') or detail.get('message_direction')):
                continue
            for doc in origin['collateral_records']:
                if mid not in (doc.get('source_message_ids') or []):
                    continue
                role = 'request' if mid in (doc.get('request_message_ids') or []) else 'result'
                if ((detail.get('sender_id') and detail['sender_id'] != doc.get(role + '_sender_id'))
                        or (detail.get('message_direction') and detail['message_direction'] != doc.get(role + '_direction'))):
                    return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
    if mid and _SCOPE_WITHDRAWN.match(message.get('raw_text') or ''):
        if not (src or linked or collateral):
            return state, history, 'REFERENCE_NOT_FOUND'
        if collateral:
            if src and any(src.get(k) != message.get(k) for k in ('sender_id', 'message_direction')):
                return state, history, 'REFERENCE_PARTICIPANT_MISMATCH'
            if message.get('target_quote_id') or message.get('target_ordinal') is not None or mid == message['message_id']:
                return state, history, 'REFERENCE_TARGET_CONFLICT'
            if old is not None:
                return e['load_state'](old, dict(message, reply_to_message_id=mid)), old_history, ''
    if old is None:
        return state, history, ''
    if not (src or linked or collateral):
        return state, history, 'REFERENCE_NOT_FOUND'
    named, ordinal = message.get('target_quote_id'), message.get('target_ordinal')
    if named is not None or ordinal is not None:
        # 独立新报只能放弃已核实的历史背景，不能替无效引用或冲突档位兜底。
        order = (src or {}).get('offer_quote_order') or linked
        if (named is not None and (not isinstance(named, str) or named not in linked)
                or ordinal is not None and (type(ordinal) is not int or not 1 <= ordinal <= len(order)
                    or order[ordinal - 1] not in linked or named is not None and order[ordinal - 1] != named)):
            return state, history, 'REFERENCE_TARGET_CONFLICT'
    raw = message.get('raw_text') or ''
    intent = _amendment_handler('am_intent')(message)
    if re.search(r'(?:撤销|作废|取消)\s*成交|成交\s*(?:撤销|作废|取消)', raw):
        linked_deals = [d for d in old.get('deals') or [] if mid in (
            d.get('source_message_id'), d.get('updated_message_id'), d.get('confirm_message_id'))]
        if len(linked_deals) != 1 or linked_deals[0].get('status') != 'confirmed':
            return state, history, 'REFERENCE_TARGET_CONFLICT'
    tenors = e['_source_tenors'](raw)
    old_terms = {((old.get('business_quotes') or {}).get(k, {}).get('fields') or {}).get('tenor') for k in linked}
    if not old_terms and src:
        old_terms = e['_source_tenors'](src.get('raw_text', ''))
    new_tenor = len(tenors) == 1 and not tenors.intersection(old_terms)
    independent = intent == 'NEW_INQUIRY' or (intent != 'MODIFY' and new_tenor
                  and not re.search(r'撤|取消|作废|成交|验券|送券|清单|换券|对券|兑券', raw))
    # 只有一份日期桶可提交。先在原引用范围内识别券单动作，再决定能否独立新报；
    # 即使没有借出动词，独立期限行也不能带着旧结果改写今日同券。
    if collateral and (independent or tenors and re.search(r'[\n；;。]', raw)):
        if (re.search(r'通过|不收|没过|过了|可押|不可押|合格|打折|折扣|折算|[送验对兑补换撤]券|清单', raw)
                or _context_collateral_candidate(message, origin)):
            return state, history, 'REFERENCE_MULTI_DAY_ACTION'
    if independent:
        for key in ('reply_reference', 'reply_to_message_id', 'reply_snapshot', 'target_quote_id', 'target_ordinal'):
            message.pop(key, None)
        message['historical_reference_id'] = mid
        return state, history, ''
    if collateral or re.search(r'[对验兑送补换]券|撤|取消|作废|改|更正|调整|补户|清算', raw) or intent == 'MODIFY':
        return e['load_state'](old, message), old_history, ''
    return state, history, 'REFERENCE_UNRESOLVED'


def _money_rule_turn(message, state, e, security_base_state, master_data_json, images_present, *, receipt_base=None):
    fast = None
    detail = None
    raw_orig = message['raw_text'].strip()
    raw = _guard_handler('cg_strip_broker')(raw_orig).strip()
    kind = message.get('content_type', 'text')
    has_pic_tag = bool(re.search('\\[/pic/[^\\]]+\\]', raw_orig, re.I))
    text_fast = kind == 'text' and not (has_pic_tag and images_present)
    standalone_terms = re.fullmatch('\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿|万))\\s*[,，]?\\s*(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*', raw, re.I)
    active = [i for i in state['inquiries'] if i['status'] != 'cancelled']
    direction_question = re.fullmatch('(?:(隔夜|O/N|ON|\\d+\\s*(?:[dDmM天日]|个月))\\s*(\\d+(?:\\.\\d+)?\\s*(?:kw|k|w|e|亿元|万元|亿|万))\\s*[,，]?\\s*)?(?:你)?(出|借)(?:吗|不)[?？]?', raw, re.I)
    special = None
    is_private = e['_privacy_filtered'](message)
    proposal = None
    pure_image = bool(has_pic_tag and not re.sub(r'\[/pic/[^\]]+\]', '', raw_orig, flags=re.I).strip())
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
    elif text_fast and _CW_PURE_FACE_RE.fullmatch(raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and len(active) == 1
          and not any(message.get(k) for k in ('reply_to_message_id', 'reply_reference', 'target_quote_id', 'target_ordinal'))
          and re.fullmatch(
              r'\s*(?:再来|再要|另来)\s*' + e['NUM'] + r'\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:可以不|可以吗|行吗|吧)?[?？!！。~～]?\s*',
              raw, re.I)
          and len(e['_amounts'](raw)) == 1
          and (message.get('conversation_type') != 'group' or active[0].get('counterparty_sender_id') == message['sender_id'])):
        fast = e['apply_events'](message, state, [{'event_type': 'open', 'fields': {}}])
    elif text_fast and _guard_handler('cg_third_party_ask')(raw):
        # "上家是哪家" / "你家2.93e等哪家~": a question about a third party carries no action -> no model call, no change (cf. G8).
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and re.fullmatch(
            r'(?:(?:这笔|那笔|这个|我方|我们|我)[，,\s]*)?(?:先|暂时|暂|还是)?'
            r'(?:不(?:要|拿|收|借|出|做|接|成交)|拿不了|接不了|做不了|不行|没法做)(?:了|啦|哈|吧)?[~～，,。!！\s]*', raw):
        # 拒绝当前提议不等于撤销已建单据。该句打断提议，后续应答不得跨过否定句成交。
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('[\\w（）()\\- \\t]*?(?:等待|等(?!于|级|额|份))[ \\t]*[\\w（）()\\-]+[。！!~～]?', raw) and (not re.search('改|换|加|减|发|借|出|利率|金额|利息|期限|^\\s*\\d', raw)) and (not e['_source_tenors'](raw)) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and active and re.fullmatch('(?:(?:刚才|刚刚|之前|已经)?(?:说|他说|对方说)?(?:已经|已)?还[钱款]了?|(?:我|我们)?(?:去)?(?:看|查|核实|确认)(?:一下|下))[。！!~～]?', raw):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif (text_fast and not e['_source_tenors'](raw) and not e['_rates'](raw)
          and (e['_collateral_label'](re.sub('^(?:我|我们)?(?:押|压)?', '', raw).replace(' ', ''))
               or _guard_handler('cg_asset_class_only')(raw))):
        fast = e['apply_events'](message, state, [{'event_type': 'collateral'}])
    elif text_fast and len(active) == 1 and (len(e['_amounts'](raw)) == 1) and re.fullmatch(
            r'(?:(?:只剩|改为|改成|减到|减至|合计|总计)\s*\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万)'
            r'|\d+(?:\.\d+)?\s*(?:kw|k|w|e|亿元|万元|亿|万)\s*(?:合计|总计))[。！!~～]?',
            raw, re.I) and (not raw.startswith('只剩') or message['message_direction'] == 'received'):
        fast = e['apply_events'](message, state, [{'event_type': 'update', 'target_id': active[0]['inquiry_id'], 'fields': {'amount_wan': e['_amounts'](raw)[0]}}])
    elif text_fast and standalone_terms and (len(active) <= 1) and e['_amounts'](standalone_terms[1]):
        values = e['_amounts'](standalone_terms[1])
        fields = {'amount_wan': values[0], 'tenor': e['_tenor'](standalone_terms[2])}
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event])
    elif (text_fast and direction_question and (len(active) <= 1)
          and (not direction_question[1] or e['_amounts'](direction_question[2]))):
        fields = {'funding_direction': e['_direction_from_source'](message, 'sender')}
        if direction_question[1]:
            dq_values = e['_amounts'](direction_question[2])
            fields.update(tenor=e['_tenor'](direction_question[1]), amount_wan=dq_values[0])
        event = {'event_type': 'update' if active else 'open', 'fields': fields}
        if active:
            event['target_id'] = active[0]['inquiry_id']
        fast = e['apply_events'](message, state, [event, {'event_type': 'question', 'question_field': 'acceptance'}])
    elif text_fast and re.fullmatch('(?:隔夜|O/N|ON|\\d+\\s*[dDmM天日])?\\s*(?:还有(?:吗|不)?|还出(?:吗|不)?|有吗|有不)[?？~～]?', raw, re.I):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.search('拆\\s*[一二三四五六七八九两0-9]+\\s*笔', raw) and (not e['_amounts'](raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'question', 'question_field': 'unknown'}])
    elif text_fast and re.fullmatch(r'1{1,6}\s*[?？!！~～。.]*', raw):
        # 单独的 1 / 11 / 111（含问号与标点）顶层意图拦截，绝不进入金额/利率槽位，即使当前 pending_question 为 amount_wan
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and re.fullmatch('\\d+[?？]?', raw) and (not ((state.get('pending_question') or {}).get('question_field') == 'amount_wan' and (state.get('pending_question') or {}).get('target_id'))):
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif text_fast and (_guard_handler('cg_is_ack')(raw) or _guard_handler('cg_is_invitation')(raw)
                        or re.fullmatch('(?:早早?|谢谢|稍等)(?:[，,\\s~～!！。]*)', raw, re.I)):
        # 应答语通用口径: an acknowledgement never reaches the model; its meaning comes from the most recent content (am_finalize).
        fast = e['apply_events'](message, state, [{'event_type': 'ack'}])
    elif (text_fast and len(raw) <= 36 and re.search('谢谢|感谢|辛苦|多谢', raw)
          and not re.sub(r'谢谢|感谢|辛苦|多谢|麻烦|老板|老师|经理|您好|你好|你|您|早上|上午|下午|晚上|'
                         r'好(?:的)?|了|啦|哈|呀|啊|哒|嗯|嘞|滴|呢|哦|噢|[,，.!！。~～\s]', '', raw)):
        # 单纯致谢没有机构、账户或交易员依据。带有明确交易动作的句子仍走原流程。
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and (not state['inquiries']) and (not state['quotes']) and (not re.search('借|出|回购|隔夜|券|\\d|账户|户|利率|金额|价格|资金|整量|散量|早还|宽松', raw)):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    elif text_fast and _money_fast_chitchat_noop(raw, message, state, active, e):
        fast = e['apply_events'](message, state, [{'event_type': 'noop'}])
    if fast is None and text_fast:
        q_events = _money_fast_single_question(raw, message, state, active, e)
        if q_events is not None:
            fast = e['apply_events'](message, state, q_events)
    if fast is None and text_fast:
        try:
            events = _context_market_events(message, e, state)
            if events is None and detail and not detail.get('mixed') and _context_collateral_only(detail):
                events = [{'event_type': 'collateral'}]
            if events is None:
                handler = globals().get('context_fast_events')
                if handler is None:
                    from huaxia.context_fast_rules import context_fast_events as handler
                events = handler(message, state, e, receipt_base=receipt_base)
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
        if not (fast.get('message_analysis') or {}).get('observation_only') and (
                not fast.get('independent_market') or (detail or {}).get('mixed')):
            fast = _attach_collateral(fast, message, candidate=detail, images_missing=missing)
        _funding_handler('fb_annotate_quotes')(fast, message, state, e)
        fast = _amendment_handler('am_finalize')(fast, message)
        fast = _finalize_money_workflow_result(fast, message, security_base_state, master_data_json)
    return fast, message


def _money_current_events(parsed, message, state):
    """历史只为本轮补证。纯引用旧消息的模型事件不能在本轮重复建单、写价或改状态。"""
    if not isinstance(parsed, dict) or not isinstance(parsed.get('events'), list):
        return parsed
    current = message['message_id']
    ref = message.get('reply_reference')
    reply = message.get('reply_to_message_id') or (ref.get('message_id') if isinstance(ref, dict) else None)
    target = message.get('target_quote_id')
    # 指定了报价时以该档为准。同一原消息上的其他档不能扩大可修改目标。
    allowed = {target} if target else ({reply} if reply else set())
    cited_quotes = []
    if allowed:
        linked = (state.get('message_quote_links') or {}).get(reply) or []
        for key, record in (state.get('business_quotes') or {}).items():
            entity = record.get('entity_id')
            if (target and target in (key, entity)) or (not target and (
                    key in linked or reply in (record.get('message_ids') or []))):
                allowed.update(v for v in (key, entity) if v)
                if target and reply and reply in (record.get('message_ids') or []):
                    allowed.add(reply)
        for quote in state.get('quotes') or []:
            keys = {v for v in (quote.get('quote_id'), quote.get('business_quote_id')) if v}
            source = quote.get('source_message_id')
            if (keys & allowed) or (not target and reply and reply == source):
                allowed.update(keys)
                if source:
                    allowed.add(source)
                    if ((not reply or source == reply or keys.intersection(linked))
                            and quote.get('status') not in ('cancelled', 'withdrawn')
                            and not quote.get('superseded_by_quote_id') and quote.get('source_text_complete') is not False):
                        cited_quotes.append(keys | {source})
    targets, active = set(), set()
    if target:
        for item in state.get('inquiries') or []:
            iid = item.get('inquiry_id')
            if not iid or item.get('status') == 'cancelled':
                continue
            active.add(iid)
            links = {iid, item.get('business_quote_id')}
            if not item.get('inherited_price_invalid') and 'QUOTE_CONDITIONS_UNMET' not in (item.get('issues') or []):
                proof = (item.get('field_sources') or {}).get('rate_pct') or {}
                links.add(item.get('source_quote_id') or proof.get('quote_id'))
            if links & allowed:
                targets.add(iid)
    raw = _guard_handler('cg_strip_broker')(message.get('raw_text') or '')
    engine = _engine()
    closed_quotes = engine['_interrupted_quote_refs'](state, message)
    has_amount = bool(engine['_amounts'](raw))
    has_rate = bool(engine['_rates'](raw))
    keep = []
    for event in parsed['events']:
        if not isinstance(event, dict):
            keep.append(event)
            continue
        if event.get('event_type') == 'question':
            # 只有本轮确实在问要素时才建立待答状态，历史追问不能重新占用本轮焦点。
            if _volume_change_notice(raw):
                continue
            if (not state.get('inquiries') and not reply and not target
                    and not _guard_handler('CG_FIELD').search(raw)
                    and not _guard_handler('CG_NUMERIC').search(raw) and not engine['_source_tenors'](raw)):
                continue
            if not (any(_guard_handler(k).search(raw) for k in (
                    'CG_ACCOUNT_QUESTION', 'CG_INSTRUCTION_QUESTION', 'CG_QUESTION', 'CG_FIELD'))
                    or re.search(r'询问|问下|请问|请教|麻烦报|报一下|报个|谁|几[天笔个家]|有无|有没|有没有|可不|能不能|是不是|对不对|行不|呢|[么嘛][。！!~～\s]*$', raw)):
                continue
            topics = {m.lastgroup for m in _guard_handler('CG_FIELD').finditer(raw)}
            # 进度追问不能凭在谈询价补出报户请求。加减量的过程通知也没有金额待答项。
            if (event.get('question_field') in ('our_account_raw', 'counterparty_account_raw')
                    and re.search(r'进度|进展|结果|消息|如何|怎么|咋样|反馈|出来|顺利|搞定', raw)
                    and 'account' not in topics and not re.search(r'户|产品|机构|哪家|哪个|谁|发给|发到|收款|付款|用什么|走什么', raw)):
                continue
            if (event.get('question_field') == 'amount_wan' and _guard_handler('cg_no_numeric_volume_change')(message)
                    and not any(_guard_handler(k).search(raw) for k in ('CG_ACCOUNT_QUESTION', 'CG_INSTRUCTION_QUESTION', 'CG_QUESTION'))
                    and not re.search(r'多少|几|有无|能否|问|报量|呢', raw)):
                continue
            if (topics == {'rate'} and _guard_handler('CG_ACCOUNT_QUESTION').search(raw)
                    and not re.search(r'利率债|押|券|结算|清算|交易员|户名|评级', raw)):
                event = dict(event, question_field='rate_pct')
        # 在来源列表加上本轮编号并不能证明之前的价量是新行情。
        fields = event.get('fields') or {}
        # 先剔除误填进产品栏的押品类别，再按报价要素和证据判重。真实产品和其他有效档位仍独立处理。
        if event.get('event_type') == 'quote':
            classes = {key for key in ('our_account_raw', 'counterparty_account_raw')
                       if _guard_handler('cg_asset_class_only')(fields.get(key))}
            if classes:
                fields = {k: v for k, v in fields.items() if k not in classes}
                event = dict(event, fields=fields, field_sources={
                    k: v for k, v in (event.get('field_sources') or {}).items() if k not in classes})
        # 对手身份来自会话或明确的机构角色，不能把押品、报价条件中的片段写成对方机构。
        institution = fields.get('counterparty_institution_raw')
        if (event.get('event_type') in ('quote', 'open', 'update') and institution
                and institution != message.get('counterparty_institution')
                and (_guard_handler('cg_collateral_issuer_only')(raw, institution)
                     or (event.get('event_type') != 'open' and message.get('message_direction') == 'sent'
                         and not re.search(r'对手|对方|机构|你行|你司|你们|收款方|付款方|融入方|融出方', raw)))):
            fields = {k: v for k, v in fields.items() if k != 'counterparty_institution_raw'}
            event = dict(event, fields=fields, field_sources={
                k: v for k, v in (event.get('field_sources') or {}).items() if k != 'counterparty_institution_raw'})
        if (event.get('event_type') == 'open' and not (reply or target or has_amount or has_rate)
                and not engine['_source_tenors'](raw) and not engine['_direction_from_source'](message, 'sender')
                and not _guard_handler('CG_NEW_REQUEST').search(raw)
                and not _guard_handler('cg_deal_intent')(raw)
                and not any(isinstance(v, str) and v and v in raw for k, v in fields.items() if k.endswith('_raw'))):
            continue
        if (event.get('event_type') == 'quote' and not has_amount and not has_rate
                and not engine['_source_tenors'](raw) and not engine['_explicit_quote_reprice'](raw)):
            # 无字段的引用只传递归属。须同时引用当轮和同一有效档位，不能借此补价量或混入其他档。
            refs = set(event.get('source_message_ids') or [])
            prior = refs - {current}
            if (fields or current not in refs or not prior or not any(prior <= aliases for aliases in cited_quotes)):
                continue
        # 无字段依据的单字称谓或代词不是改户动作，不能使本来没有业务的轮次产生变更。
        if (event.get('event_type') == 'update' and fields and not (reply or target)
                and not (event.get('clear_fields') or event.get('amount_delta_wan') or event.get('resolve_issues'))
                and all(k in ('our_account_raw', 'counterparty_account_raw', 'counterparty_institution_raw')
                        and isinstance(v, str) and len(v.strip()) < 2 for k, v in fields.items())):
            continue
        clear = event.get('clear_fields')
        if (event.get('event_type') == 'update' and clear and isinstance(clear, list)
                and not (fields or reply or target or event.get('resolve_issues') or event.get('amount_delta_wan'))
                and not engine['CLEAR_INSTRUCTION'].search(raw)
                and all(name in engine['CONTEXT_FIELDS'] and name.endswith('_raw') for name in clear)):
            # 模型用清空建议表达“未提供”时，只忽略唯一目标上全部为空且没有原始凭证的空操作。
            # 有任何已填项、未知字段或明确清空指令，交回原来的字段证据与成交保护。
            candidates = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled'
                          and (not event.get('target_id') or event['target_id'] == i.get('inquiry_id'))]
            if (len(candidates) == 1 and all((candidates[0].get('fields') or {}).get(k) is None
                    and k not in (candidates[0].get('field_sources') or {}) for k in clear)):
                continue
        if (event.get('event_type') == 'update' and not (reply or target or has_amount or has_rate)
                and (not fields or set(fields) <= {'amount_wan', 'rate_pct'}
                     or (not engine['_source_tenors'](raw) and not engine['_direction_from_source'](message, 'sender')
                         and set(fields) <= {'funding_direction', 'tenor', 'amount_wan', 'rate_pct'}))
                and not event.get('clear_fields') and not event.get('amount_delta_wan')
                and not _guard_handler('CG_RESOLUTION').search(raw)):
            existing = [i for i in state.get('inquiries') or [] if i.get('status') != 'cancelled'
                        and (not event.get('target_id') or i.get('inquiry_id') == event.get('target_id'))]
            # 无待核事项的空解除建议不改变焦点，不把旧询价反向置为待核。
            if (len(existing) == 1 and not existing[0].get('issues')
                    and existing[0].get('review_status') != 'needs_clarification'
                    and existing[0].get('inquiry_id') not in (state.get('blocked_inquiries') or {})
                    and all((existing[0].get('fields') or {}).get(k) == value for k, value in fields.items())):
                continue
        if target and event.get('event_type') in ('update', 'cancel', 'ambiguous', 'ack', 'question'):
            # 显式目标不能被模型建议的其他询价或当前焦点替换。
            if event.get('target_id') and event['target_id'] not in targets:
                continue
            if not event.get('target_id') and state.get('inquiries'):
                if len(targets) != 1:
                    continue
                if len(active) > 1 or event['event_type'] in ('ack', 'question'):
                    event = dict(event, target_id=next(iter(targets)))
        ids = list(event.get('source_message_ids') or [])
        for values in (event.get('field_sources') or {}).values():
            if isinstance(values, list):
                ids.extend(values)
        if fields.get('rate_pct') is not None and not has_rate:
            basis = (event.get('field_sources') or {}).get('rate_pct') or ids
            if any((state.get('sources') or {}).get(mid, {}).get('rate_requires_review') for mid in basis):
                event = dict(event, fields={k: v for k, v in fields.items() if k != 'rate_pct'},
                             field_sources={k: v for k, v in (event.get('field_sources') or {}).items() if k != 'rate_pct'})
        if event.get('event_type') in ('open', 'quote') and closed_quotes.intersection(ids):
            continue
        if ids and current not in ids:
            # 明确引用允许取原报价作为本轮依据，新报价仍须来自当前消息。
            if event.get('event_type') == 'quote' or not allowed.intersection(ids):
                continue
        if event.get('event_type') == 'update':
            event = _funding_handler('fb_paired_account_update')(event, message, state, engine, _guard_handler)
        if len(parsed['events']) == 1 and event.get('event_type') in ('open', 'update'):
            event = _funding_handler('fb_restated_draft')(event, message, state, engine, _guard_handler)
        keep.append(event)
    # 一条明确的报息只出现一次。保护同一条里的不同期限、主体、金额门槛和分档条件。
    if (len(keep) > 1 and all(isinstance(x, dict) and x.get('event_type') == 'quote' for x in keep)
            and not (target or reply or has_amount or engine['_source_tenors'](raw))
            and len(engine['_rates'](raw)) == 1 and '\n' not in raw
            and not any(engine['_quote_limits'](raw).values())
            and not re.search(r'分别|每档|每家|分档|另|多笔|[、；;]', raw)):
        allowed_terms = {'funding_direction', 'rate_pct', 'tenor'}
        distinct, seen = [], set()
        for item in keep:
            values = item.get('fields') or {}
            if set(values) <= allowed_terms and values.get('rate_pct') in engine['_rates'](raw):
                # 目标、凭证、方向、期限或条件不同仍保留。独立档位不能阻止其他重复项去重。
                key = json.dumps({k: v for k, v in item.items() if k != 'reason'}, sort_keys=True)
                if key in seen:
                    continue
                seen.add(key)
            distinct.append(item)
        keep = distinct
    return dict(parsed, events=keep)


def _money_post_turn(parsed_for_scan, message, state, security_base_state, master_data_json, e, repeated):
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
        if not (special.get('message_analysis') or {}).get('observation_only') and (
                not special.get('independent_market') or (detail or {}).get('mixed')):
            special = _attach_collateral(special, message, candidate=detail)
        _funding_handler('fb_annotate_quotes')(special, message, state, e)
        special = _amendment_handler('am_finalize')(special, message)
        if guard_actions:
            special.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
        special = _finalize_money_workflow_result(special, message, security_base_state, master_data_json, fast_path=False)
        return special
    structured = _context_market_events(message, e, state)
    parsed_input = {'events': structured} if structured is not None else parsed_for_scan
    output = e['finish_context'](parsed_input, message, state)
    items = parsed_for_scan.get('collateral_items') if isinstance(parsed_for_scan, dict) else None
    result = loads_workflow_object(output['result_json'], 'result')
    result['state'] = loads_workflow_object(output['state_json'], 'state')
    result = _attach_collateral(result, message, model_items=items, candidate=detail)
    _funding_handler('fb_annotate_quotes')(result, message, state, e)
    result = _amendment_handler('am_finalize')(result, message)
    if guard_actions:
        result.setdefault('message_analysis', {})['model_guard_actions'] = guard_actions
    result = _finalize_money_workflow_result(result, message, security_base_state, master_data_json, fast_path=False)
    return result
