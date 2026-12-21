"""纯结构回归。用随机标识验证模型引用，不依赖档案或模型服务。"""
import copy
import json
import uuid

import pytest

from huaxia.context_workflow import _money_model_view, _money_prompt_json, _money_restore_events
from huaxia.model_json_check import check_json
from scripts.build_shim_workflows import build
from scripts.build_workflow import verify_sandbox_code


def _envelope():
    mid, old, cid, quote, inq, user = (uuid.uuid4().hex for _ in range(6))
    return {
        'current_message': {'message_id': mid, 'reply_to_message_id': old, 'conversation_id': cid,
                            'source_account_id': user, 'raw_text': 'msg-1'},
        'inquiries': [{'inquiry_id': inq, 'field_sources': {
            'rate_pct': {'message_ids': [old], 'quote_id': quote}}}],
        'recent_messages': [{'message_id': old, 'sender_id': user}],
        'quotes': [{'quote_id': quote, 'source_message_id': old, 'field_sources': {'amount_wan': [old]}}],
        'focus_id': inq, 'pending_question': {'target_id': inq},
    }


def test_local_refs_round_trip_without_replacing_text_or_state():
    a = _envelope()
    expected = copy.deepcopy(a)
    projected, refs = _money_model_view(a)
    assert a == expected and projected == _money_model_view(_envelope())[0]
    m = projected['current_message']
    assert m['raw_text'] == a['current_message']['raw_text']
    assert m['reply_to_message_id'] == projected['recent_messages'][0]['message_id']
    assert m['reply_to_message_id'] == projected['quotes'][0]['field_sources']['amount_wan'][0]
    assert projected['focus_id'] == projected['inquiries'][0]['inquiry_id']
    event = {'event_type': 'update', 'target_id': projected['focus_id'],
             'source_message_ids': [m['message_id']], 'field_sources': {'rate_pct': [m['reply_to_message_id']]},
             'fields': {'amount_wan': 0, 'our_account_raw': 'msg-1', 'rate_pct': None}, 'reason': None,
             'resolve_issues': False, 'clear_fields': ['tenor']}
    before = copy.deepcopy(event)
    restored = _money_restore_events({'events': [event]}, refs)['events'][0]
    assert event == before
    assert restored['source_message_ids'] == [a['current_message']['message_id']]
    assert restored['field_sources']['rate_pct'] == [a['recent_messages'][0]['message_id']]
    assert restored['target_id'] == a['focus_id']
    assert 'reason' not in restored and restored['resolve_issues'] is False
    assert restored['clear_fields'] == ['tenor']
    assert restored['fields'] == {'amount_wan': 0, 'our_account_raw': 'msg-1'}


def test_foreign_target_and_non_message_evidence_are_rejected():
    a, refs = _money_model_view(_envelope())
    for patch in ({'target_id': uuid.uuid4().hex}, {'target_id': a['current_message']['message_id']},
                  {'field_sources': {'rate_pct': [a['focus_id']]}}, {'source_message_ids': ['']}):
        with pytest.raises(ValueError, match='SOURCE_ID_INVALID'):
            _money_restore_events({'events': [dict(event_type='update', **patch)]}, refs)


def test_prompt_budget_pins_reference_and_drops_unseen_aliases():
    a = _envelope()
    rows = [{'quote_id': uuid.uuid4().hex, 'source_message_id': uuid.uuid4().hex} for _ in range(45)]
    first = a['quotes'][0]
    a['quotes'].extend(rows)
    refs = {}
    view = json.loads(_money_prompt_json(a, {'focus_id': first['quote_id']}, a['current_message'],
                                         limit=1024, model_refs=refs))
    assert view['context_truncated']
    assert refs[view['quotes'][0]['quote_id']] == first['quote_id']
    assert rows[0]['quote_id'] not in refs.values() and rows[-1]['quote_id'] in refs.values()


def test_duplicate_document_and_duplicate_array_entries_are_distinct():
    schema = {'type': 'object', 'properties': {'events': {'type': 'array', 'items': {'type': 'number'}}},
              'additionalProperties': False, 'required': ['events']}
    text = json.dumps({'events': [0, 0]})
    fence = chr(96) * 3
    r = check_json(text + '\n' + fence + 'json\n' + text + '\n' + fence, schema)
    assert r['ok'] == 'yes' and json.loads(r['checked']) == {'events': [0, 0]}
    for bad in (text + '{"events":[]}', '{"events":[],"events":[]}', '{"events":[false]}',
                '{"events":[],"extra":0}', '{"events":[NaN]}', text + ' trailing', '{}', fence + text):
        rejected = check_json(bad, schema)
        assert rejected['ok'] == 'no' and not rejected['checked']


@pytest.mark.parametrize('domain,count', [('spot', 2), ('money', 4)])
def test_each_llm_branch_validates_before_merging_and_after_one_correction(domain, count):
    graph = build(domain)['workflow']['graph']
    nodes = {n['id']: n['data'] for n in graph['nodes']}
    edges = {(e['source'], e['sourceHandle'], e['target']) for e in graph['edges']}
    assert len(nodes) == len(graph['nodes']) and len(edges) == len(graph['edges'])
    paths = [k for k in nodes if k.endswith('events')]
    assert len(paths) == count
    ok, bad = '{"events":[]}', '{"events":[{}]}'
    for name in paths:
        check, test, retry, recheck, join = [name + k for k in ('check','valid','retry','retrycheck','join')]
        assert (test, 'true', join) in edges and (test, 'false', retry) in edges
        assert (retry, 'source', recheck) in edges and (recheck, 'source', join) in edges
        assert nodes[retry]['structured_output_enabled']
        assert nodes[join]['variables'] == [[recheck, 'checked'], [check, 'checked']]
        passed, rejected = verify_sandbox_code(check, nodes[check]['code'], [((v,), None) for v in (ok, bad)])
        assert passed['ok'] == 'yes' and rejected['reason'] == 'MISSING_REQUIRED'
        with pytest.raises(ValueError, match='INVALID_CORRECTION'):
            verify_sandbox_code(recheck, nodes[recheck]['code'], [((bad,), None)])
        merge = nodes[name[:-6] + 'merge']
        select = {entry['variable']: entry['value_selector'] for entry in merge['variables']}
        assert select['model_output'] == [join, 'output']
        if domain == 'money':
            assert select['model_refs_json'] == [('image' if name.startswith('image') else 'text') + 'prompt', 'model_refs_json']



def test_reference_packet_checks_prior_state_even_for_same_message():
    from huaxia.context_workflow import _money_ref_scope, _money_bound_refs
    obj = _envelope()
    msg = obj['current_message']
    state = json.dumps({'inquiries': obj['inquiries'] + [{'inquiry_id': uuid.uuid4().hex}]})
    _, refs = _money_model_view(obj)
    packet = {'scope': _money_ref_scope(msg, refs, state), 'refs': refs}
    assert _money_bound_refs(packet, msg, state) == refs
    moved = json.dumps({'inquiries': list(reversed(json.loads(state)['inquiries']))})
    with pytest.raises(ValueError):
        _money_bound_refs(packet, msg, moved)
    with pytest.raises(ValueError):
        _money_bound_refs(packet, dict(msg, conversation_id=uuid.uuid4().hex), state)
    for invalid in (None, 0, '', '  ', [], {}):
        with pytest.raises(ValueError):
            _money_restore_events({'events': [{'event_type': 'update', 'target_id': 'inq-1'}]},
                                  {'inq-1': invalid})


@pytest.mark.parametrize('reference', ['reply_to_message_id', 'target_quote_id'])
def test_cited_quote_and_its_original_message_are_equivalent(reference):
    from huaxia.context_workflow import _money_current_events
    obj = _envelope()
    q = obj['quotes'][0]
    message = dict(obj['current_message'])
    msg_id, quote_id = q['source_message_id'], q['quote_id']
    message.pop('reply_to_message_id')
    message[reference] = msg_id if reference == 'reply_to_message_id' else quote_id
    history = {'event_type': 'quote', 'source_message_ids': [msg_id]}
    other = {'event_type': 'update', 'source_message_ids': [uuid.uuid4().hex]}
    for source in (msg_id, quote_id):
        item = {'event_type': 'update', 'field_sources': {'rate_pct': [source]}}
        payload = {'events': [other, item, history]}
        assert _money_current_events(payload, message, obj)['events'] == [item]
        assert not _money_current_events(payload, {'message_id': message['message_id']}, obj)['events']
    live = dict(history, source_message_ids=[msg_id, message['message_id']])
    assert _money_current_events({'events': [live]}, message, obj)['events'] == [live]


def test_omitted_null_or_empty_update_cannot_change_focus():
    from huaxia.context_guards import cg_guard_events
    msg = _envelope()['current_message']
    first, second = uuid.uuid4().hex, uuid.uuid4().hex
    state = {'inquiries': [{'inquiry_id': k, 'status': 'confirmed', 'fields': {}}
                            for k in (first, second)], 'focus_id': first}
    for value in ({}, {'fields': None}, {'fields': {}}):
        event = dict(value, event_type='update', target_id=second)
        rows, actions = cg_guard_events([event], msg, state)
        assert not rows and 'DROP_EMPTY_UPDATE' in actions
    clear = {'event_type': 'update', 'target_id': second, 'clear_fields': ['tenor']}
    rows, _ = cg_guard_events([clear], msg, state)
    assert rows[0]['clear_fields'] == clear['clear_fields']


def test_model_output_must_survive_utf8_transport():
    for bad in (0xD800, 0xDC00):
        s = json.dumps(chr(bad))
        assert check_json(s, {'type': 'string'})['ok'] == 'no'
    out = check_json(json.dumps(chr(0x1F642)), {'type': 'string'})
    assert out['ok'] == 'yes' and json.loads(out['checked'].encode()) == chr(0x1F642)


def test_truncated_fenced_echo_requires_a_complete_identical_first_object():
    schema = {'type': 'object', 'additionalProperties': False, 'required': ['events'],
              'properties': {'events': {'type': 'array', 'items': {'type': 'number'}}}}
    original = json.dumps({'events': [3, 3]})
    fence = chr(96) * 3
    echo = fence + 'json\n' + original[:-1] + '\n' + fence
    accepted = check_json(original + '\n' + echo, schema)
    assert accepted['ok'] == 'yes' and json.loads(accepted['checked']) == {'events': [3, 3]}
    for bad in (echo, original[:-1], original + original[:-1], original + echo.replace('3', '9'),
                original + echo + 'x', original + echo[:-1], original + echo.replace(']', ''),
                original + echo + echo):
        assert check_json(bad, schema)['ok'] == 'no'

def test_hint_scope_is_normalized_but_required_event_and_hint_keys_are_checked():
    nodes = build('spot')['workflow']['graph']['nodes']
    schema = next(n['data']['structured_output']['schema'] for n in nodes if n['id'] == 'texteventsretry')
    event_schema = schema['properties']['events']['items']
    hint = schema['properties']['entity_type_hints']['items']
    valid_entity = hint['properties']['entity_types']['items']['enum'][0]
    name = uuid.uuid4().hex
    item = {'text': name, 'entity_types': [valid_entity]}
    entry = {'intent': event_schema['properties']['intent']['enum'][0], 'entity_type_hints': [item]}
    checked = check_json(json.dumps({'events': [entry]}), schema)
    normalized = json.loads(checked['checked'])
    assert normalized == {'events': [{'intent': entry['intent']}], 'entity_type_hints': [item]}
    for malformed in ({'entity_type_hints': [item]}, dict(entry, entity_type_hints={}),
                      dict(entry, entity_type_hints=[{'text': name}]),
                      dict(entry, fields={'counter_market_quote_side': uuid.uuid4().hex})):
        assert check_json(json.dumps({'events': [malformed]}), schema)['ok'] == 'no'


def test_snapshot_side_allows_the_parsers_own_bilateral_code():
    graph = build('spot')['workflow']['graph']
    node = next(n['data'] for n in graph['nodes'] if n['id'] == 'texteventsretry')
    schema = node['structured_output']['schema']
    intent = schema['properties']['events']['items']['properties']['intent']['enum'][0]
    for side in ('bid', 'ofr', 'bilateral'):
        payload = {'events': [{'intent': intent, 'fields': {'counter_market_quote_side': side}}]}
        checked = check_json(json.dumps(payload), schema)
        assert checked['ok'] == 'yes' and json.loads(checked['checked']) == payload


def test_unneeded_resolution_proposal_does_not_create_a_review():
    from huaxia.context_workflow import _money_current_events
    iid = uuid.uuid4().hex
    active = {'inquiry_id': iid, 'status': 'draft', 'fields': {'amount_wan': 500}}
    message = {'message_id': uuid.uuid4().hex, 'raw_text': '…'}
    event = {'event_type': 'update', 'target_id': iid, 'resolve_issues': True}
    state = {'inquiries': [active]}
    assert _money_current_events({'events': [event]}, message, state)['events'] == []
    # 有未解事项时仍由证据校验器决定能否解除。
    state['blocked_inquiries'] = {iid: uuid.uuid4().hex}
    assert _money_current_events({'events': [event]}, message, state)['events'] == [event]


def test_query_and_interruption_have_different_quote_scopes():
    from huaxia.context_engine import _interrupted_quote_refs
    messages = [uuid.uuid4().hex for _ in range(3)]
    qids = [uuid.uuid4().hex for _ in messages]
    state = {
        'seen_message_ids': messages,
        'sources': {mid: {'raw_text': ''} for mid in messages},
        'quotes': [{'quote_id': qids[i], 'source_message_id': messages[i],
                    'fields': {'tenor': '7D'}} for i in (0, 2)],
    }
    old = state['sources'][messages[1]]
    old['raw_text'] = '有没有'
    assert not _interrupted_quote_refs(state, {'conversation_type': 'private'})
    old['raw_text'] = '停报'
    assert _interrupted_quote_refs(state, {'conversation_type': 'private'}) == {messages[0], qids[0]}
    assert not _interrupted_quote_refs(state, {'conversation_type': 'group'})


def test_confirmed_multi_row_evidence_is_not_pooled():
    from huaxia.context_workflow import _guard_handler
    from huaxia.funding_blocks import fb_paired_account_update
    from huaxia import context_engine
    target = uuid.uuid4().hex
    event = {'event_type': 'update', 'target_id': target, 'fields': {'amount_wan': 3000}}
    raw = '\n'.join('发给 ' + uuid.uuid4().hex for _ in range(2))
    msg = {'message_direction': 'received', 'raw_text': raw}
    state = {'inquiries': [{'inquiry_id': target, 'status': 'confirmed', 'fields': {'amount_wan': 2000}}]}
    with pytest.raises(ValueError, match='SOURCE_ID_INVALID'):
        fb_paired_account_update(event, msg, state, vars(context_engine), _guard_handler)
    assert state['inquiries'][0]['fields']['amount_wan'] == 2000



def _review_input(text, direction):
    return dict(message_id=uuid.uuid4().hex, raw_text=text, source_text_complete=True,
                message_direction=direction, message_time='2026-02-01T10:00:00+08:00',
                conversation_type='private', sender_id=uuid.uuid4().hex,
                source_account_id=uuid.uuid4().hex, conversation_id=uuid.uuid4().hex, content_type='text')


@pytest.mark.parametrize('direction', ['sent', 'received'])
def test_composite_rate_is_one_unpriced_review_and_not_a_later_rate_source(direction):
    from huaxia.context_workflow import prepare_context
    from huaxia.context_engine import _check_field, ContextError
    from huaxia.workflow_wire import loads_workflow_object
    numbers = [1.84, 0.14, 1.23, 1.65]
    text = '出 7D ' + '+'.join(str(x) for x in numbers)
    msg = _review_input(text, direction)
    response = prepare_context(json.dumps(msg, ensure_ascii=False))
    assert response['fast'] == 'yes'
    result = loads_workflow_object(response['result_json'], 'result')
    st = loads_workflow_object(response['state_json'], 'state')
    assert result['processing_status'] == 'needs_clarification'
    assert result['message_analysis']['fact_kind'] == 'COMPOSITE_RATE_REVIEW'
    assert not st.get('quotes') and not st.get('inquiries') and not st.get('deals')
    assert not result['business_rows'] and not result.get('deal_results')
    assert len(result['money_rows']) == len(result['money_row_links']) == 1
    row, = result['money_rows']
    assert row['intent'] == '行情' and row['_risk']
    assert row['our_rate'] is None and row['counter_rate'] is None
    src = st['sources'][msg['message_id']]
    assert src['raw_text'] == text and src['rate_requires_review']
    for val in numbers:
        with pytest.raises(ContextError, match='RATE_REQUIRES_REVIEW'):
            _check_field('rate_pct', val, [src], st, {}, {})
    later = dict(msg, message_id=uuid.uuid4().hex, raw_text='利率 2.18')
    assert _check_field('rate_pct', 2.18, [src, later], st, {}, {}) == 2.18


def test_simple_and_labelled_rate_messages_do_not_use_composite_rule():
    from huaxia import context_engine
    from huaxia.funding_blocks import fb_composite_rate
    from huaxia.context_workflow import _guard_handler
    for text in ('出 7D 2.00', '出 7D 1.86-1.89', '出 7D 1.85+0.12+1.95 分档', '出 7D 1.85+0.12 14D 1.95'):
        msg = _review_input(text, 'sent')
        assert fb_composite_rate(msg, context_engine.initial_state(msg),
                                 vars(context_engine), _guard_handler, text) is None



def test_single_spoken_rate_echo_is_not_several_market_legs():
    from huaxia.context_workflow import _money_current_events
    source = _review_input('利率 1.57', 'sent')
    event = {'event_type': 'quote', 'fields': {'tenor': '7D', 'rate_pct': 1.57, 'funding_direction': '出'},
             'source_message_ids': [source['message_id']]}
    same = {'events': [copy.deepcopy(event), copy.deepcopy(event)]}
    assert len(_money_current_events(same, source, {})['events']) == 1
    assert len(same['events']) == 2
    other = copy.deepcopy(same)
    other['events'][1]['fields']['tenor'] = '14D'
    assert len(_money_current_events(other, source, {})['events']) == 2
    multiple = dict(source, raw_text='利率 1.57；利率 1.57')
    assert len(_money_current_events(same, multiple, {})['events']) == 2


@pytest.mark.parametrize('text', ('好的，验券', '对券可以', '收到，验一下券哈', 'OK，我来对券', '可以验券了', '验券的反馈，收到！', 'OK，验券通知', '对券结果没问题'))
def test_unbound_verification_ack_is_observation(text):
    from huaxia.context_workflow import prepare_context
    from huaxia.workflow_wire import loads_workflow_object
    for side in ('sent', 'received'):
        msg = _review_input(text, side)
        out = prepare_context(json.dumps(msg, ensure_ascii=False))
        assert out['fast'] == 'yes'
        result = loads_workflow_object(out['result_json'], 'result')
        current = loads_workflow_object(out['state_json'], 'state')
        assert result['processing_status'] == 'ok' and not result.get('issues')
        assert result['message_analysis']['observation_only']
        assert not any(result.get(k) for k in ('business_rows', 'quote_results', 'message_items',
                                                'deal_results', 'collateral_results', 'changes'))
        assert not any(current.get(k) for k in ('collateral_records', 'collateral_seen_ids', 'deals', 'inquiries'))


def test_verification_ack_does_not_replace_documents_requests_or_bound_replies():
    from huaxia.context_guards import cg_unbound_verification_ack
    for value in ('好的', '麻烦验券', '请帮我对券，收到没', '可以对券吗', '好的验券 123456.IB',
                  '可以，验券通过', '可以对券，借7天', '好的，验券不行', '可以，补券验券',
                  '收到，验券，利率债', '可以验券，折扣95', '好的，验券，成交', '不可以验券',
                  '好，我来对券，约定号一二三', '可以验券  [/pic/1]', '验券已完成', '可以验券吗？', '麻烦发验券结果', '好的，验券未通过', '验券结果两只可以', '对券结果有了吗'):
        assert not cg_unbound_verification_ack(_review_input(value, 'received'), {})
    message = _review_input('可以对券', 'sent')
    assert cg_unbound_verification_ack(message, {})
    assert not cg_unbound_verification_ack(message, {'collateral_records': [{'record_id': 'bound'}]})
    for key, value in [('target_quote_id', 'Q7'), ('reply_to_message_id', 'prior'),
                       ('reply_reference', {'message_id': 'm1'}), ('source_text_complete', False),
                       ('content_type', 'mixed')]:
        assert not cg_unbound_verification_ack(dict(message, **{key: value}), {})


def test_current_tenor_restatement_is_invariant_to_optional_model_field():
    from huaxia.context_engine import _restated_tenor
    src = _review_input('7D 2亿 1.75', 'received')
    fields = {'amount_wan': 20000, 'rate_pct': 1.75, 'tenor': '7D'}
    update = {'amount_wan': 20000, 'rate_pct': 1.75}
    event = {'event_type': 'update', 'fields': update}
    assert _restated_tenor(src, fields, update, event) == '7D'
    assert _restated_tenor(src, fields, dict(update, tenor='14D'), event) is None
    assert _restated_tenor(src, fields, dict(update, rate_pct=1.76), event) is None
    assert _restated_tenor(src, fields, dict(update, amount_wan=40000), event) is None
    for text in ('7D 2亿 1.75？', '原利率2亿 1.75', '7D 2亿 1.75；14D 2亿 1.75',
                 '7D 2亿 1.75 还是 1.76', '7D 2亿 1.75，3亿', '如果7D 2亿 1.75', '7D 2亿 1.75，不要了'):
        assert _restated_tenor(dict(src, raw_text=text), fields, update, event) is None
    assert _restated_tenor(dict(src, source_text_complete=False), fields, update, event) is None
    assert _restated_tenor(src, fields, update, dict(event, event_type='open')) is None
    assert _restated_tenor(src, fields, update, dict(event, clear_fields=['tenor'])) is None


def test_absent_field_clear_does_not_disturb_ongoing_inquiry():
    from huaxia.context_workflow import _money_current_events
    from huaxia.context_engine import _patch, ContextError
    src = _review_input('稍等', 'sent')
    update = {'event_type': 'update', 'target_id': 'Q',
              'clear_fields': ['our_account_raw', 'counterparty_trader_raw']}
    row = {'inquiry_id': 'Q', 'fields': {'our_account_raw': None}, 'status': 'draft', 'field_sources': {}}
    state = {'inquiries': [row]}
    def accepted(message, op):
        return _money_current_events({'events': [op]}, message, state)['events']
    assert accepted(src, update) == []
    for change in ({'target_id': 'other'}, {'clear_fields': ['unknown']}, {'fields': {'amount_wan': 1000}},
                   {'amount_delta_wan': -10}, {'resolve_issues': True}, {'clear_fields': ['rate_pct']}):
        event = dict(update, **change)
        assert accepted(src, event) == [event]
    assert accepted(dict(src, raw_text='户名改为未知'), update) == [update]
    assert accepted(dict(src, reply_to_message_id='q1'), update) == [update]
    row['fields']['our_account_raw'] = '合成甲户'
    assert accepted(src, update) == [update]
    with pytest.raises(ContextError, match='CLEAR_WITHOUT_EVIDENCE'):
        _patch(state, row, {}, {}, update, src)
    assert row['fields']['our_account_raw'] == '合成甲户'
    row['fields'].clear()
    state['inquiries'].append(dict(row, inquiry_id='R'))
    assert accepted(src, dict(update, target_id=None))
    assert accepted(src, update) == []


def test_inquiry_view_ids_are_read_only_and_strictly_bound():
    from huaxia.context_amendments import am_link_inquiry_views
    p = {'business_quote_id': 'Q', 'inquiry_id': 'I', 'status': 'needs_clarification', 'version': 5, 'fields': {}}
    registry = {'Q': {'quote_id': 'Q', 'entity_type': 'inquiry', 'entity_id': 'I', 'version': 5}}
    before = copy.deepcopy(registry)
    view = copy.deepcopy(p)
    am_link_inquiry_views([view], registry)
    assert view == dict(p, quote_id='Q', quote_version=5)
    for mod in ({'entity_type': 'quote'}, {'entity_id': 'other'}, {'quote_id': 'other'}, {'version': 4}):
        v = copy.deepcopy(p)
        am_link_inquiry_views([v], {'Q': dict(registry['Q'], **mod)})
        assert v == p
    for mod in ({'quote_id': 'R'}, {'quote_version': 7}, {'business_quote_id': 'unseen'}):
        v = dict(p, **mod)
        am_link_inquiry_views([v], registry)
        assert v == dict(p, **mod)
    assert registry == before


def test_single_rate_echo_requires_identical_business_meaning():
    from huaxia.context_workflow import _money_current_events
    src = _review_input('利率 1.62', 'received')
    base = {'event_type': 'quote', 'fields': {'rate_pct': 1.62}, 'source_message_ids': [src['message_id']]}
    def check(other):
        response = _money_current_events({'events': [base, other]}, src, {})
        return len(response['events'])
    assert check(dict(base, reason='echo')) == 1
    assert check(dict(base, fields={'tenor': '7D', 'rate_pct': 1.62})) == 2
    assert check(dict(base, target_id='new')) == 2
    assert check(dict(base, conditions=['separate'])) == 2
    assert check(dict(base, fields={'rate_pct': 1.62, 'our_account_raw': '甲户'})) == 2
    assert check(dict(base, fields={'rate_pct': 1.63})) == 2


@pytest.mark.parametrize('side', ['sent', 'received'])
def test_collateral_issuer_is_not_counterparty(side):
    from huaxia.context_workflow import _money_current_events
    msg = _review_input('', side)
    key, name = 'counterparty_institution_raw', '甲方银行'
    suggestion = {'event_type': 'quote', 'fields': {'rate_pct': 1.63, 'tenor': '7D', key: name},
                  'field_sources': {key: [msg['message_id']]}}
    def checked(t, **extra):
        return _money_current_events({'events': [suggestion]}, dict(msg, raw_text=t, **extra), {})['events'][0]
    for t in ('7D 1.63，押甲方银行存单', '7D 1.63，押品发行机构：甲方银行',
              '对方收 7D 1.63，甲方银行发行的存单可押', '你们出7D 1.63，质押券只收甲方银行的债'):
        current = checked(t)
        assert key not in current['fields'] and key not in current['field_sources']
        assert current['fields']['rate_pct'] == 1.63
        assert checked(t, counterparty_institution=name)['fields'][key] == name
    for t in ('7D 1.63，对手是甲方银行，押利率债', '本次收款方：甲方银行，押甲方银行存单 7D 1.63'):
        assert checked(t)['fields'][key] == name
    assert suggestion['fields'][key] == name


def test_split_direction_keeps_root_after_all_sources_are_checked():
    from huaxia.context_engine import _patch
    def apply(source_is_complete):
        msg = _review_input('分两笔，第一笔 100 万', 'sent')
        orig = dict(msg, raw_text='出 7D', message_id='base')
        next_msg = dict(orig, message_id='repeat', source_text_complete=source_is_complete)
        state = {'sources': {'base': orig, 'repeat': next_msg}, 'business_date': msg['message_time'][:10],
                 'explicit_split': {'message_id': msg['message_id'], 'fields': {'funding_direction': '出'},
                                    'field_sources': {'funding_direction': {'message_ids': ['base']}}}}
        item = {'inquiry_id': 'Q', 'field_sources': {}, 'fields': {}, 'issues': []}
        _patch(state, item, {'funding_direction': '出'}, {'funding_direction': ['base', 'repeat']},
               {'event_type': 'open'}, msg)
        return item['field_sources']['funding_direction']
    assert apply(True)['message_ids'] == ['base']
    assert apply(False)['message_ids'] == ['base', 'repeat']
