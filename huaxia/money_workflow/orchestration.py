"""资金工作流多分句原子调度与公共入口编排（prepare_context / prepare_prompt / contextual_result）。"""

import copy
import hashlib
import json
import re

if not (globals().get('_DIFY_SANDBOX') or '__file__' not in globals()):
    from huaxia.message_scope import message_scope, scope_history, scope_reply
    from huaxia.conversation_state import (
        conversation_finish_units, conversation_part, conversation_plan, conversation_reference_issue,
    )
    from huaxia.workflow_wire import (
        loads_workflow_field, loads_workflow_object, pack_workflow_field, validate_money_deal_changes,
    )
    from huaxia.money_workflow.compaction import (
        _MONEY_END_KEYS, _build_money_entity_lookup_requests, _compact_money_state, _context_security_scan,
        _decode_event_output, _money_bound_refs, _money_prompt_json, _money_ref_scope,
        _money_restore_events, _pack_money_output, _safe_money_passthrough_field, _security_context_output,
        _security_prompt_output, _unpack_master_data_field, _unwrap_model_json_text,
    )
    from huaxia.money_workflow.rules_bridge import (
        _amendment_handler, _engine, _finalize_money_workflow_result, _funding_handler,
        _match_standard_names, _money_current_events, _money_ignored, _money_ignored_source,
        _money_post_turn, _money_rule_turn, _money_turn_day, _ocr_trace,
    )

def prepare_context(message_json, state_json='{}', history_json='[]', images_present=False, master_data_json='[]'):
    e = _engine()
    # Dify 的可选输入可能以空值传入。统一成默认空列表，非空畸形 JSON 仍交主数据校验。
    if master_data_json is None or master_data_json == '':
        master_data_json = '[]'
    else:
        master_data_json = _unpack_master_data_field(master_data_json)
    message = (
        loads_workflow_field(message_json, 'message')
        if isinstance(message_json, str)
        else copy.deepcopy(loads_workflow_field(message_json, 'message'))
    )
    e['validate_message'](message)
    state = e['load_state'](state_json, message)
    if isinstance(history_json, str):
        history = loads_workflow_field(history_json or '[]', 'history')
    elif history_json is None:
        history = []
    elif isinstance(history_json, list):
        history = list(history_json)
    else:
        history = history_json
    if not isinstance(history, list):
        raise ValueError('HISTORY_ARRAY_REQUIRED')
    message.pop('historical_reference_id', None)
    state, history, reference_error = _money_turn_day(message, state, history, e)
    security_base_state = copy.deepcopy(state)
    # 仅扫描外部不可信输入（当前消息与增量历史）；历史已入库 state 已在先前轮次逐轮校验，避免长会话触达节点上限
    security = _context_security_scan({'message': message, 'history': history})
    if security['verdict'] == 'block':
        output = _security_context_output(message, state, security)
        return dict(output, fast='yes', image_mode='no', message_json='{}',
                    security_base_state_json=output['state_json'], history_json='[]', master_data_json='[]')
    if reference_error:
        result = _money_ignored(dict(message, raw_text='', source_raw_text=message['raw_text']), state, reference_error)
        return dict(result, fast='yes', image_mode='no', security_base_state_json=result['state_json'],
                    message_json='{}', history_json='[]', master_data_json='[]')
    history = [old for old in history if not isinstance(old, dict) or not (
        old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
        or old.get('processing_status') in ('needs_clarification', 'security_blocked'))]
    for old in history:
        e['validate_message'](old)
        if old['conversation_id'] != message['conversation_id'] or old['source_account_id'] != message['source_account_id']:
            raise ValueError('CROSS_CONVERSATION_HISTORY')
        if e['_privacy_filtered'](old) or e['_money_private_conflict'](old, state):
            continue
        if e['_date'](old) in (state['business_date'], e['_date'](message)) and e['_instant'](old) <= e['_instant'](message):
            existing = state['sources'].get(old['message_id'])
            if existing:
                if any((existing.get(k) != old.get(k) for k in ('sender_id', 'message_time', 'message_direction'))):
                    raise ValueError('SOURCE_CONTENT_CHANGED')
                original = existing.get('source_raw_text')
                orig_text = original if original is not None else existing['raw_text']
                new_raw = old.get('source_raw_text') if old.get('source_raw_text') is not None else old['raw_text']
                digest = existing.get('_raw_text_sha256')
                if digest:
                    raw_same = (hashlib.sha256(str(new_raw or '').encode('utf-8')).hexdigest() == digest)
                else:
                    raw_same = (orig_text == new_raw)
                if not raw_same:
                    raise ValueError('SOURCE_CONTENT_CHANGED')
            else:
                prev, ignored = message_scope(old, 'money')
                if ignored:
                    _money_ignored_source(e, state, prev, ignored)
                else:
                    # 历史仅可补证据。对手账号须由当前合法消息单独确定。
                    e['_record_source'](state, prev, bind_peer=False)
    history = scope_history(history, 'money')
    # 接收器和工作流调用方使用两种视觉开关名。任何显式关闭都优先于附件存在。
    disabled = message.get('llm_enabled') is False or any(
        str(message.get(key) or '').strip().lower() == 'off' for key in ('vision', 'vision_mode'))
    can_transcribe = images_present and not disabled
    scoped, reason = message_scope(message, 'money', images_present=can_transcribe)
    if not reason and disabled and scoped.get('content_type') == 'image':
        reason = 'IMAGE_SKIPPED'
    if reason:
        ref = _amendment_handler('am_reference')(message)[0] if reason == 'WITHDRAWN_COPY' else None
        result = _money_ignored(scoped, state, reason, withdrawal_ref=ref)
        return dict(result, fast='yes', image_mode='no', security_base_state_json=result['state_json'],
                    message_json='{}', history_json='[]', master_data_json='[]')
    message = scope_reply(scoped, 'money')
    plan = _money_plan(message, state, e)
    if plan:
        fast = _money_run_units(message, state, plan, e, master_data_json)
        if fast is not None and (
            fast.get('processing_status') == 'needs_clarification'
            or (fast.get('message_analysis') or {}).get('money_effect_blocked')
        ):
            fast_issues = [
                iss for iss in (fast.get('issues') or [])
                if isinstance(iss, dict) and iss.get('code')
            ]
            if not fast_issues:
                fast_issues = [
                    {'code': flg.get('code')}
                    for flg in (fast.get('review_flags') or [])
                    if isinstance(flg, dict) and flg.get('code')
                ]
            fast = _money_atomic_rollback(message, state, e, master_data_json, fast_issues, plan)
    else:
        fast, message = _money_rule_turn(message, state, e, security_base_state, master_data_json, images_present)
    kind = message.get('content_type', 'text')
    has_pic_tag = bool(re.search(r'\[/pic/[^\]]+\]', message['raw_text'], re.I))
    if fast:
        return _pack_money_output(
            fast,
            extra={
                'fast': 'yes',
                'image_mode': 'yes' if can_transcribe and (kind in ('image', 'mixed') or has_pic_tag) else 'no',
                'security_base_state_json': '',
                'message_json': pack_workflow_field(message, 'message'),
                'history_json': '',
                'master_data_json': master_data_json if (isinstance(master_data_json, str) and len(master_data_json) <= 74999) else '',
            },
        )
    return {
        'fast': 'no',
        'image_mode': 'yes' if can_transcribe and (kind in ('image', 'mixed') or has_pic_tag) else 'no',
        'security_base_state_json': _compact_money_state(
            copy.deepcopy(security_base_state),
            current_mid=security_base_state.get('last_message_id'),
            max_chars=70000, preserve_input=True,
        ),
        'result_json': '{}',
        'state_json': _compact_money_state(state, current_mid=message.get('message_id'), max_chars=70000),
        'processing_status': '',
        'message_json': pack_workflow_field(message, 'message'),
        'history_json': _safe_money_passthrough_field(history[-16:] if isinstance(history, list) else history, 'history', '[]'),
        'master_data_json': _safe_money_passthrough_field(master_data_json, 'master', '[]'),
        'collateral_results_json': '[]',
        'quote_results_json': '[]',
        'business_records_json': '[]',
        'amendment_results_json': '[]',
        'message_analysis_json': '{}',
        'deal_results_json': '[]',
        'entity_lookup_requests_json': '[]',
    }


def _money_plan(message, state, e):
    plan = conversation_plan(message, 'money')
    mid = message['message_id']
    if (message.get('conversation_type') == 'group' or message.get('source_text_complete') is False
            or e['_privacy_filtered'](message) or e['_date'](message) != state.get('business_date')
            or message.get('content_type', 'text') != 'text' and message.get('ocr_status') != 'ok'
            or mid in state.get('seen_message_ids', ()) or mid in state.get('message_quote_links', {})
            or mid in state.get('collateral_seen_ids', ())
            or any(q.get('source_message_id') == mid for q in state.get('quotes') or ())
            or state.get('last_message_time') and e['_instant'](message) < e['_instant'](
                {'message_time': state['last_message_time']})):
        return []
    if (not 2 <= len(plan) <= 40 or conversation_reference_issue(message)
            or e['_money_private_conflict'](message, state, message.get('reply_to_message_id'))):
        return []
    if ({u['action'] for u in plan} <= {'amend', 'hold', 'cancel'}
            and _amendment_handler('am_instruction_issue')(message, state, e)):
        return []
    ref = _amendment_handler('am_reference')(message)[0]
    if ref and any(u['action'] == 'collateral' for u in plan) and any(
            ref in (c.get('source_message_ids') or []) for c in state.get('collateral_records') or []):
        for unit in plan:
            unit['uses_reference'] = unit['action'] == 'collateral'
    return plan


def _money_unit_master(master, raw, unit):
    """主数据命中仍基于原文区间，只向当前句投递完整落在该区间内的证据。"""
    try:
        value = json.loads(master) if isinstance(master, str) else master
    except (ValueError, TypeError):
        return master
    if not isinstance(value, dict) or not isinstance(value.get('fuzzy_matches'), list):
        return master
    offset = unit['start'] - (len(raw) - len(raw.lstrip()))
    hits = []
    for hit in value['fuzzy_matches']:
        if not isinstance(hit, dict):
            continue
        a, b = hit.get('start'), hit.get('end')
        if type(a) is int and type(b) is int and offset <= a < b <= offset + len(unit['text']):
            hits.append(dict(hit, start=a-offset, end=b-offset))
    return dict(value, fuzzy_matches=hits)


def _money_field_source_ids(val):
    if isinstance(val, str) and val.strip():
        return [val.strip()]
    if isinstance(val, list):
        return [x.strip() for x in val if isinstance(x, str) and x.strip()]
    if isinstance(val, dict):
        out = []
        for k in ('message_ids', 'source_message_ids', 'message_id', 'quote_id'):
            out.extend(_money_field_source_ids(val.get(k)))
        return out
    return []


def _money_unit_evidence(parsed, units, e, *, ungrounded=None, current_mid=None, refs=None):
    """模型只请求一次。按当句独有的要素分发提议，不依据数组位置猜测所属句。"""
    answers = [{'events': [], 'collateral_items': []} for _ in units]
    if not isinstance(parsed, dict) or not isinstance(parsed.get('events'), list) or len(parsed['events']) > 40:
        return answers
    cues = [(e['_amounts'](u['text']), e['_rates'](u['text']), e['_source_tenors'](u['text'])) for u in units]
    all_cues = [set().union(*(c[pos] for c in cues)) for pos in range(3)]
    full_text = '\n'.join(u['text'] for u in units)
    has_shorthand_rate = bool(re.search(r'(?:^|\s)\d{2}\s*(?:给你|给吧|给|就按)', full_text))
    current_ids = set()
    if isinstance(current_mid, str) and current_mid:
        current_ids.add(current_mid)
    if isinstance(refs, dict):
        for alias, real in refs.items():
            if current_mid and real == current_mid:
                current_ids.add(alias)
        if 'msg-0' in refs and not current_mid:
            current_ids.add('msg-0')
    roles = {'open': ('inquiry', 'take', 'quote'), 'quote': ('quote', 'inquiry'),
             'update': ('take', 'amend', 'inquiry', 'quote', 'ticket'), 'cancel': ('cancel',),
             'collateral': ('collateral',), 'ack': ('ack',), 'question': ('inquiry', 'quote', 'take'),
             'noop': ('other',)}
    for event in parsed['events']:
        if (not isinstance(event, dict) or not isinstance(event.get('event_type'), str)
                or not isinstance(event.get('fields') or {}, dict)
                or not isinstance(event.get('field_sources') or {}, dict)):
            continue
        actions = roles.get(event['event_type'], ())
        choices = {i for i, unit in enumerate(units) if unit['action'] in actions}
        event_ungrounded = []
        delta_val = event.get('amount_delta_wan')
        has_delta = delta_val is not None
        if has_delta:
            try:
                delta_abs = abs(float(delta_val))
            except (TypeError, ValueError):
                delta_abs = None
            if delta_abs is None or delta_abs not in all_cues[0]:
                event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
        field_sources = event.get('field_sources') or {}
        for key, value in (event.get('fields') or {}).items():
            if value is None:
                continue
            src_ids = _money_field_source_ids(field_sources.get(key))
            external_source = bool(current_ids and src_ids and any(sid not in current_ids for sid in src_ids))
            if key in ('amount_wan', 'rate_pct', 'tenor'):
                pos = ('amount_wan', 'rate_pct', 'tenor').index(key)
                check_val = value
                if key == 'tenor' and isinstance(value, str):
                    try:
                        check_val = e['_tenor'](value)
                    except Exception:  # noqa: BLE001
                        check_val = value
                if external_source:
                    if (type(check_val) in (str, int, float) and check_val in all_cues[pos]
                            and any(sid in current_ids for sid in src_ids)):
                        choices = {i for i in choices if check_val in cues[i][pos]}
                    continue
                if not (type(check_val) in (str, int, float) and check_val in all_cues[pos]):
                    if key == 'amount_wan' and not has_delta:
                        event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
                    elif key == 'rate_pct' and not has_shorthand_rate:
                        event_ungrounded.append('NUMBER_NOT_IN_SOURCE')
                    elif key == 'tenor':
                        event_ungrounded.append('TENOR_NOT_IN_SOURCE')
                choices = {i for i in choices if type(check_val) in (str, int, float) and check_val in cues[i][pos]}
            elif key.endswith('_raw') and isinstance(value, str) and value:
                if external_source:
                    if value in full_text and any(sid in current_ids for sid in src_ids):
                        choices = {i for i in choices if value in units[i]['text']}
                    continue
                choices = {i for i in choices if value in units[i]['text']}
        if len(choices) == 1:
            events = answers[choices.pop()]['events']
            if event not in events:
                events.append(event)
        elif not choices and event_ungrounded and ungrounded is not None:
            ungrounded.extend(event_ungrounded)
    candidates = [i for i, unit in enumerate(units) if unit['action'] == 'collateral']
    if len(candidates) == 1 and isinstance(parsed.get('collateral_items'), list):
        answers[candidates[0]]['collateral_items'] = parsed['collateral_items']
    return answers


def _money_unit_sources(parsed, mid, sub):
    def rebind(value):
        if isinstance(value, list):
            return [rebind(item) for item in value]
        if isinstance(value, dict):
            return {k: rebind(v) for k, v in value.items()}
        return sub if value == mid else value
    events = []
    for event in parsed['events']:
        patch = {k: rebind(event[k]) for k in ('source_message_ids', 'field_sources') if k in event}
        events.append(dict(event, **patch))
    return dict(parsed, events=events)


def _money_merged_rows(merged, records):
    """一次提交只投影同一业务对象的末版，整张券单逐行保留。"""
    wide, business = {}, {}
    for n, (_, _, result) in enumerate(records):
        rows, links = result.get('money_rows') or [], result.get('money_row_links') or []
        if len(rows) != len(links):
            raise RuntimeError('MONEY_ROW_LINKS_MISMATCH')
        grouped = {}
        quote_ids = []
        for j, (row, link) in enumerate(zip(rows, links)):
            key = next(((k, link[k]) for k in ('collateral_id', 'deal_id', 'inquiry_id', 'quote_id')
                        if link.get(k)), (n, j))
            if key[0] == 'collateral_id':
                key += (row.get('intent'),)
            if key[0] == 'quote_id':
                quote_ids.append(key)
            grouped.setdefault(key, []).append((row, link))
        wide.update(grouped)
        # 业务简表的行情行不带主键，按本句的原始 quote_results 顺序与宽表行情链接对齐。
        quotes = iter(quote_ids)
        for j, row in enumerate(result.get('business_rows') or []):
            key = next(((k, row[k]) for k in ('deal_id', 'inquiry_id', 'quote_id') if row.get(k)), (n, j))
            if row.get('intent_category') == '行情':
                key = next(quotes, key)
            business[key] = row
    merged['business_rows'] = list(business.values())
    merged['money_rows'] = [row for group in wide.values() for row, _ in group]
    merged['money_row_links'] = [link for group in wide.values() for _, link in group]
    validate_money_deal_changes(merged, merged['state'], merged['message_id'])
    return merged


def _money_run_units(message, state, plan, e, master, post=None):
    """逐句执行本域规则。需要模型时保留未提交前态，后置只重放一次。"""
    records, current = [], state
    def receipt(unit):
        return unit.get('boundary_source') == 'document' and unit['action'] == 'ticket'
    receipt_base = None
    for n, unit in enumerate(plan, 1):
        part = conversation_part(message, unit, n)
        if not receipt(unit):
            receipt_base = None
        elif (receipt_base is None and n < len(plan) and receipt(plan[n])
              and not any(message.get(k) is not None for k in (
                  'reply_to_message_id', 'reply_reference', 'reply_snapshot', 'target_quote_id', 'target_ordinal'))):
            receipt_base = current['inquiries']
        if message.get('ocr_status') == 'ok':
            part['content_type'] = 'text'
        if not unit.get('uses_reference'):
            for k in ('reference_source_account_id', 'reference_conversation_id', 'reference_counterparty_id',
                      'withdrawn_message_id', 'target_record_id', 'collateral_record_id', 'list_revision'):
                part.pop(k, None)
        local = _money_unit_master(master, message['raw_text'], unit)
        if unit['action'] == 'hold':
            result = _funding_handler('fb_fact')(part, current, e, 'UNCHANGED_TERMS')
            result = _amendment_handler('am_finalize')(result, part)
            result = _finalize_money_workflow_result(result, part, current, local)
        else:
            result, effective = _money_rule_turn(
                part, copy.deepcopy(current), e, current, local, False, receipt_base=receipt_base)
            if result is None:
                if post is None:
                    return None
                result = post(n, effective, current, local)
        records.append((unit, part, result))
        current = result['state']
    merged = conversation_finish_units(message, state, records, 'money')
    # 后句没有引用时，也要按完整消息校验重投。档位顺序包含本轮各段行情。
    saved = merged['state']
    mid = message['message_id']
    metadata = saved['sources'][mid]
    e['_record_source'](saved, message)
    saved['sources'][mid] = {**metadata, **saved['sources'][mid]}
    order = [q['quote_id'] for q in saved['quotes'] if q.get('source_message_id') == mid]
    if order:
        saved['sources'][mid]['offer_quote_order'] = order
    # 最后一段无法代表整条的实体顺序和放行条件，合并后按末版重新生成下标和查找请求。
    merged = _match_standard_names(merged, master, message)
    merged['entity_lookup_requests'] = _build_money_entity_lookup_requests(merged, message)
    return _money_merged_rows(merged, records)


def _money_atomic_rollback(message, base_state, e, master, issues, plan):
    """P0-8 整条原子回滚：保持前态所有业务与验券账本不变，仅推进版本与已见消息号。"""
    mid = message['message_id']
    rolled = copy.deepcopy(base_state)
    e['_record_source'](rolled, message)
    rolled['version'] = int(base_state.get('version') or 0) + 1
    rolled['last_message_id'] = mid
    if not rolled.get('last_message_time') or e['_instant'](message) >= e['_instant']({'message_time': rolled['last_message_time']}):
        rolled['last_message_time'] = message['message_time']
    seen = list(rolled.get('seen_message_ids') or [])
    if mid not in seen:
        seen.append(mid)
    rolled['seen_message_ids'] = seen[-200:]
    norm_issues = []
    for item in issues or []:
        code = item.get('code') if isinstance(item, dict) else str(item)
        if not code:
            continue
        entry = {'message_id': mid, 'code': code}
        if entry not in norm_issues:
            norm_issues.append(entry)
    if not norm_issues:
        norm_issues = [{'message_id': mid, 'code': 'MONEY_UNIT_UNRESOLVED'}]
    st_issues = list(rolled.get('issues') or [])
    for entry in norm_issues:
        if entry not in st_issues:
            st_issues.append(entry)
    rolled['issues'] = st_issues[-20:]
    out = e['_state_output'](rolled, [], message, 'needs_clarification')
    out['version'] = rolled['version']
    out['final_results'] = []
    out['quote_results'] = []
    out['deal_results'] = []
    out['amendment_results'] = []
    out['collateral_results'] = copy.deepcopy(base_state.get('collateral_records') or [])
    out['business_records'] = copy.deepcopy(list((rolled.get('business_quotes') or {}).values()))
    out['message_items'] = []
    out['message_intents'] = []
    out['issues'] = norm_issues
    out['targets_reconciled'] = True
    out['deals_synced'] = True
    primary_code = norm_issues[0]['code']
    warning = '模型输出含未接地要素或分句冲突，整条消息已原子回滚，请人工核对'
    segments = [
        dict(segment_id=idx, start=u['start'], end=u['end'], action=u['action'],
             boundary_source=u.get('boundary_source', 'rules'), intent=u['action'],
             target_ids=[], status='review')
        for idx, u in enumerate(plan, 1)
    ]
    out['message_analysis'] = {
        'intent': 'OTHER',
        'observation_only': True,
        'money_effect_blocked': True,
        'target_quote_id': None,
        'candidate_quote_ids': [],
        'target_resolution': primary_code,
        'fact_warning': warning,
        'target_warning': warning,
        'context_delta': {
            'objects': [],
            'segments': segments,
            'focus': rolled.get('conversation_focus') or {},
        },
    }
    out['review_flags'] = [{
        'source': 'repo-rules',
        'code': primary_code,
        'reason': warning,
        'target_ref': mid,
    }]
    out['business_rows'] = []
    out['money_rows'] = []
    out['money_row_links'] = []
    out = _match_standard_names(out, master, message)
    out['entity_lookup_requests'] = []
    validate_money_deal_changes(out, out['state'], mid)
    return out


def _money_post_units(message, state, plan, e, master, parsed, refs, repeated):
    ungrounded = []
    answers = _money_unit_evidence(
        parsed, plan, e, ungrounded=ungrounded,
        current_mid=message.get('message_id'), refs=refs,
    )
    if ungrounded:
        return _money_atomic_rollback(message, state, e, master, ungrounded, plan)

    rollback_issues = []

    def resolve(n, part, current, local):
        choice = answers[n-1]
        code = 'MONEY_UNIT_UNRESOLVED'
        try:
            if refs is not None:
                choice = _money_restore_events(choice, refs)
            choice = _money_unit_sources(choice, message['message_id'], part['message_id'])
            choice = _money_current_events(choice, part, current)
        except (TypeError, ValueError, AttributeError):
            code, choice = 'SOURCE_ID_INVALID', None
        if choice and (choice['events'] or choice['collateral_items']):
            res = _money_post_turn(choice, part, copy.deepcopy(current), current, local, e, repeated)
            if res.get('processing_status') == 'needs_clarification' or (res.get('message_analysis') or {}).get('money_effect_blocked'):
                rollback_issues.extend(res.get('issues') or [{'code': 'MONEY_UNIT_UNRESOLVED'}])
            return res
        rollback_issues.append({'code': code})
        result = _funding_handler('fb_fact')(
            part, current, e, code, warning='本句未能确定完整要素或唯一目标，请核对')
        result = _amendment_handler('am_finalize')(result, part)
        return _finalize_money_workflow_result(result, part, current, local, fast_path=False)

    merged = _money_run_units(message, state, plan, e, master, resolve)
    if (rollback_issues
            or merged.get('processing_status') == 'needs_clarification'
            or (merged.get('message_analysis') or {}).get('money_effect_blocked')):
        issues = rollback_issues or [
            iss for iss in (merged.get('issues') or [])
            if isinstance(iss, dict) and iss.get('code')
        ]
        return _money_atomic_rollback(message, state, e, master, issues, plan)
    return merged


def prepare_money_model_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json=''):
    """编号表在 Dify 代码节点间单独传递，不发给模型，也不写入状态与消息。"""
    refs = {}
    result = prepare_prompt(message_json, state_json, history_json, ocr_output, security_base_state_json, model_refs=refs)
    message = loads_workflow_field(result['message_json'], 'message')
    packet = {'refs': refs, 'scope': _money_ref_scope(message, refs, state_json)}
    result['model_refs_json'] = pack_workflow_field(packet, 'model_refs')
    return result


def prepare_prompt(message_json, state_json, history_json='[]', ocr_output='', security_base_state_json='', *, model_refs=None):
    e = _engine()
    message = loads_workflow_field(message_json, 'message')
    state = loads_workflow_object(state_json, 'state')
    original_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    history = loads_workflow_field(history_json or '[]', 'history')
    security = _context_security_scan({'message': message, 'history': history, 'ocr_output': ocr_output})
    if security['verdict'] == 'block':
        return _security_prompt_output(message, original_state, security)
    if isinstance(history, list):
        history = [
            old for old in history
            if not isinstance(old, dict) or not (
                old.get('status') in ('needs_review', 'needs_clarification', 'security_blocked')
                or old.get('processing_status') in ('needs_clarification', 'security_blocked')
            )
        ][-16:]
        history = scope_history(history, 'money')
    has_ocr_text = isinstance(ocr_output, str) and bool(ocr_output.strip())
    needs_ocr = (
        message.get('content_type') in ('image', 'mixed')
        or bool(re.search(r'\[/pic/[^\]]+\]', str(message.get('raw_text') or ''), re.I))
    )
    if needs_ocr and (not has_ocr_text):
        if message.get('content_type') == 'mixed':
            scoped, reason = message_scope(message, 'money')
            if reason:
                base = e['load_state'](original_state, scoped)
                return dict(_money_ignored(scoped, base, reason), payload_json='', message_json='{}',
                            collateral_mode='no', security_blocked='yes')
        return _security_prompt_output(message, original_state, {'rule_version': 'prompt-security-1.0', 'verdict': 'block', 'rule_ids': ['OCR_TRANSCRIPTION_MISSING'], 'findings': []})
    if ocr_output:
        ocr_failed = False
        transcription = ''
        try:
            value = _unwrap_model_json_text(ocr_output)
            doc = json.loads(value)
            if not isinstance(doc, dict):
                raise ValueError('TRANSCRIPTION_REQUIRED')
            raw_tr = doc.get('transcription')
            if not isinstance(raw_tr, str) or not raw_tr.strip():
                raise ValueError('TRANSCRIPTION_REQUIRED')
            transcription = raw_tr.strip()
        except (ValueError, TypeError):
            ocr_failed = True
        if ocr_failed:
            message['ocr_status'] = 'failed'
            non_pic_text = re.sub(r'\[/(?:pic|face)/[^\]]+\]', '', str(message.get('raw_text') or ''), flags=re.I).strip()
            if not non_pic_text:
                if not isinstance(original_state, dict) or 'inquiries' not in original_state:
                    original_state = e['load_state'](original_state, message)
                e['_record_source'](original_state, message, bind_peer=False)
                if message['message_id'] not in original_state.get('seen_message_ids', []):
                    original_state.setdefault('seen_message_ids', []).append(message['message_id'])
                issue = {'message_id': message['message_id'], 'code': 'OCR_FAILED'}
                original_state.setdefault('issues', []).append(issue)
                out_fail = e['_state_output'](original_state, [], message, 'needs_clarification')
                if issue not in out_fail.setdefault('issues', []):
                    out_fail['issues'].append(issue)
                out_fail['message_analysis'] = {
                    'intent': 'OTHER',
                    'target_quote_id': None,
                    'candidate_quote_ids': [],
                    'target_resolution': 'OCR_FAILED',
                    'reason': '图片转录失败（OCR_FAILED），坏转录未送模型，需人工查看原图',
                }
                packed = _pack_money_output(
                    out_fail,
                    extra={
                        'payload_json': '',
                        'message_json': pack_workflow_field(message, 'message'),
                        'collateral_mode': 'no',
                        'security_blocked': 'yes',
                    },
                )
                return packed
        else:
            message.setdefault('source_raw_text', message['raw_text'])
            # OCR 转录同义词归一化（只作用于 OCR 文本，聊天原文保留在 source_raw_text）；留痕原文与替换明细。
            trace = _ocr_trace(transcription)
            transcription = trace['ocr_text_normalized'] or transcription
            message['ocr_text_raw'] = trace['ocr_text_raw']
            message['ocr_text_normalized'] = trace['ocr_text_normalized']
            message['ocr_replacements'] = trace['ocr_replacements']
            message['raw_text'] = (message['raw_text'] + '\n' + transcription).strip()
            message['transcription'] = transcription
            message['ocr_status'] = 'ok'
    message, reason = message_scope(message, 'money')
    if reason:
        base = e['load_state'](original_state, message)
        return dict(_money_ignored(message, base, reason), payload_json='', message_json='{}',
                    collateral_mode='no', security_blocked='yes')
    message = scope_reply(message, 'money')
    payload = e['model_prompt_payload'](message, state, scope_history(history, 'money'))
    kept_eids = {r.get('inquiry_id') for r in payload.get('inquiries') or ()} | {r.get('quote_id') for r in payload.get('quotes') or ()}
    ref_mid = message.get('reply_to_message_id') or ((message.get('reply_reference') or {}).get('message_id') if isinstance(message.get('reply_reference'), dict) else None)
    biz_rows = []
    for rec in _amendment_handler('am_sync')(state).values():
        if not (rec.get('active') or rec.get('entity_id') in kept_eids or (ref_mid and ref_mid in (rec.get('message_ids') or ())) or rec.get('quote_id') == message.get('target_quote_id')):
            continue
        in_kept = rec.get('entity_id') in kept_eids
        hit_ref = bool(ref_mid and ref_mid in (rec.get('message_ids') or ()))
        need_meta = (not in_kept) or hit_ref or rec.get('review_status') == 'needs_clarification' or bool(rec.get('candidate_fields'))
        keys = ('quote_id', 'entity_type', 'entity_id', 'version', 'message_ids') if need_meta else ('quote_id', 'entity_type', 'entity_id')
        slim_rec = {k: rec[k] for k in keys if rec.get(k) is not None}
        if rec.get('active') is False:
            slim_rec['active'] = False
        if rec.get('review_status') and rec.get('review_status') != 'not_required':
            slim_rec['review_status'] = rec['review_status']
        if rec.get('entity_id') not in kept_eids or rec.get('review_status') == 'needs_clarification':
            sf = e['_slim_prompt_fields'](rec.get('fields')) if '_slim_prompt_fields' in e else {k: v for k, v in (rec.get('fields') or {}).items() if v is not None and v != [] and v != {}}
            if sf:
                slim_rec['fields'] = sf
        cf = rec.get('candidate_fields')
        if isinstance(cf, dict):
            cf_slim = {k: v for k, v in cf.items() if v is not None and v != [] and v != {}}
            if cf_slim:
                slim_rec['candidate_fields'] = cf_slim
        biz_rows.append(slim_rec)
    payload['business_records'] = biz_rows
    ref_obj = {k: v for k, v in (('reply_to_message_id', message.get('reply_to_message_id')), ('reply_reference', e['_message_model_view'](message).get('reply_reference'))) if v is not None}
    if ref_obj:
        payload['reference'] = ref_obj
    raw = message['raw_text']
    collateral = bool(re.search('(?:验|兑|对|看)(?:一下|一波|看|对)?券|债券(?:代码|清单)|证券代码|券码|折扣|折算|券.*(?:通过|过了|没过)|\\b\\d{6,12}\\.[A-Za-z]{2,4}\\b', raw))
    if collateral:
        # 模型只看当前验券事实，历史行和版本选择在确定性归约时重新核对完整状态。
        context = payload['collateral_context'] = []
        for record in state.get('collateral_records') or []:
            view = {k: record[k] for k in (
                'record_id', 'kind', 'source_message_ids', 'source_message_id', 'inquiry_id', 'deal_id',
                'request_sender_id', 'request_direction', 'list_revision', 'result_revision', 'status',
                'borrower_account_raw', 'lender_account_raw', 'tenor', 'reply_status') if record.get(k) is not None}
            view['bond_items'] = [{k: b[k] for k in (
                'bond_code', 'market', 'bond_name_raw', 'row_id', 'row_version', 'face_amount_wan',
                'quantity', 'quantity_unit', 'eligibility', 'discount_ratio') if b.get(k) is not None}
                for b in record.get('bond_items') or []]
            context.append(view)
    payload = e['_model_projection'](payload)
    return {'payload_json': _money_prompt_json(payload, state, message, model_refs=model_refs),
            'message_json': pack_workflow_field(message, 'message'),
            'collateral_mode': 'yes' if collateral else 'no', 'security_blocked': 'no',
            **{key: '' for key in _MONEY_END_KEYS}}


def contextual_result(model_output, message_json, state_json, master_data_json='[]', security_base_state_json='', model_refs_json=''):
    message = loads_workflow_field(message_json, 'message')
    master_data_json = _unpack_master_data_field(master_data_json)
    e = _engine()
    state = e['load_state'](state_json, message)
    security_base_state = loads_workflow_object(security_base_state_json, 'state') if security_base_state_json else copy.deepcopy(state)
    try:
        parsed_for_scan, repeated = _decode_event_output(model_output)
    except (ValueError, TypeError):
        parsed_for_scan, repeated = model_output, False
    security = _context_security_scan({'message': message, 'raw_model_output': model_output, 'model_output': parsed_for_scan})
    if security['verdict'] == 'block':
        return _security_context_output(message, security_base_state, security)
    message, reason = message_scope(message, 'money')
    if reason:
        return _money_ignored(message, state, reason)
    message = scope_reply(message, 'money')
    plan = _money_plan(message, state, e)
    refs = None
    if model_refs_json != '':
        try:
            refs = _money_bound_refs(model_refs_json, message, state_json)
            if not plan:
                parsed_for_scan = _money_restore_events(parsed_for_scan, refs)
                parsed_for_scan = _money_current_events(parsed_for_scan, message, state)
        except (TypeError, ValueError):
            # 目标或来源失配时不允许变更询价、同步旧账本、生成草稿或使宿主再次尝试归属。
            unchanged = e['load_state'](security_base_state, message)
            result = e['_state_output'](unchanged, [], message, 'needs_clarification')
            result.update(final_results=[], targets_reconciled=True, deals_synced=True,
                          entity_lookup_requests=[], deal_results=[], business_records=[],
                          message_analysis={'observation_only': True},
                          issues=[{'message_id': message['message_id'], 'code': 'SOURCE_ID_INVALID'}],
                          review_flags=[{
                              'source': 'repo-rules',
                              'code': 'SOURCE_ID_INVALID',
                              'reason': '模型引用的目标或来源编号无效，已拦截未变更状态',
                              'target_ref': message['message_id'],
                          }])
            return _pack_money_output(result)
    if plan:
        result = _money_post_units(message, state, plan, e, master_data_json, parsed_for_scan,
                                   refs, repeated)
    else:
        result = _money_post_turn(parsed_for_scan, message, state, security_base_state, master_data_json, e, repeated)
    return _pack_money_output(result)
