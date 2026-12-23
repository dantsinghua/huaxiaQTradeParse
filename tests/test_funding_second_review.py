"""资金规则复检。以下场景只使用本文件构造的虚拟会话与内存实体。"""
import copy
import json

import pytest

from huaxia import context_engine as engine
from huaxia.context_amendments import _am_dir_subject
from huaxia.context_collateral import attach_collateral, cc_candidate
from huaxia.context_guards import cg_guard_events
from huaxia.context_workflow import _money_current_events, contextual_result, prepare_context
from huaxia.funding_blocks import _fb_dir_subject
from huaxia.guard import _detect_directions
from huaxia.repo_parser.fuzzy_enrichment import enrich_authoritative_ocr_result
from huaxia.repo_parser.mq_format import build_repo_mq_messages, evaluate_repo_deal_condition
from huaxia.repo_parser.money_rows import project_money_workflow_rows
from huaxia.repo_parser.pipeline import RepoPipeline
from huaxia.repo_parser.rules import RepoRuleOutcome, _eval_repo_deal_condition
from huaxia.repo_parser.targets import _target_dir_subject
from huaxia.workflow_wire import loads_workflow_object

OPEN = '华夏合盈46号出7D 5000万 1.8%'


def message(n, text, received=False, **extra):
    return dict(message_id=f'm{n}', conversation_id='funding-review',
                message_direction='received' if received else 'sent',
                sender_id='peer' if received else 'self', source_account_id='ours',
                message_time=f'2026-12-21T09:{n:02}:00+08:00', source_text_complete=True,
                raw_text=text, content_type='text', conversation_type='private',
                deal_condition_rule='oral_required', **extra)


def step(msg, previous=None):
    out = prepare_context(json.dumps(msg, ensure_ascii=False), json.dumps(previous or {}, ensure_ascii=False))
    if out['fast'] != 'yes':
        out = contextual_result('{"events":[]}', out['message_json'], out['state_json'],
                                out['master_data_json'], out.get('security_base_state_json', ''))
    result = loads_workflow_object(out['result_json'], 'result')
    result['state'] = loads_workflow_object(out['state_json'], 'state')
    return result


def test_progress_question_cannot_invent_account_request():
    state = step(message(1, OPEN))['state']
    candidate = {'events': [{'event_type': 'question', 'question_field': 'counterparty_account_raw'}]}
    assert not _money_current_events(candidate, message(2, '现在进展如何', True), state)['events']
    assert _money_current_events(candidate, message(2, '用哪个账户', True), state)['events']


def test_amount_change_in_progress_is_not_a_question():
    state = step(message(1, OPEN))['state']
    candidate = {'events': [{'event_type': 'question', 'question_field': 'amount_wan'}]}
    assert not _money_current_events(candidate, message(2, '我加量 稍等', True), state)['events']
    assert _money_current_events(candidate, message(2, '加量多少？', True), state)['events']


@pytest.mark.parametrize('field', ['amount_wan', 'counterparty_institution_raw', 'our_account_raw', 'acceptance'])
def test_volume_notice_cannot_create_unrelated_pending_question(field):
    from huaxia.msg_receiver_service import build_money_ui_view

    state = step(message(1, OPEN))['state']
    msg = message(2, '我加量，稍等', True)
    suggestion = {'events': [{'event_type': 'question', 'question_field': field}]}
    assert not _money_current_events(suggestion, msg, state)['events']
    pre = prepare_context(json.dumps(msg), json.dumps(state))
    assert pre['fast'] == 'yes'
    answer = step(msg, state)
    assert answer['state'].get('pending_question') == state.get('pending_question')
    assert answer['state']['inquiries'] == state['inquiries']
    assert not answer['changes'] and not answer.get('deal_results')
    assert answer['message_analysis']['ordinary_reply'] is True
    assert build_money_ui_view(msg, answer, 0.0)['summary_badge'] == '普通应答'


@pytest.mark.parametrize('question,field', [
    ('我加量，稍等，哪家机构？', 'counterparty_institution_raw'),
    ('加量，能报下金额吗', 'amount_wan'),
    ('稍后加量，发给哪个户', 'counterparty_account_raw'),
])
def test_volume_notice_with_explicit_question_keeps_evidence(question, field):
    state = step(message(1, OPEN))['state']
    proposal = {'events': [{'event_type': 'question', 'question_field': field}]}
    assert _money_current_events(proposal, message(2, question, True), state)['events'] == proposal['events']


def test_verification_ack_preserves_two_bond_history_without_new_row_or_review():
    from huaxia.msg_receiver_service import build_money_ui_view

    request = message(1, '请验券\n102381201.IB 23甲MTN001 2000\n102381202.IB 23乙MTN002 3000', True)
    previous = step(request)['state']
    assert len(previous['collateral_records']) == 1
    assert len(previous['collateral_records'][0]['bond_items']) == 2
    msg = message(2, '好的，验券')
    pre = prepare_context(json.dumps(msg), json.dumps(previous))
    assert pre['fast'] == 'yes'
    answer = step(msg, previous)
    assert answer['processing_status'] == 'ok'
    assert answer['message_analysis'].get('observation_only')
    assert answer['collateral_results'] == previous['collateral_records'] == answer['state']['collateral_records']
    for key in ('changes', 'message_items', 'issues', 'review_flags', 'business_rows', 'money_rows', 'deal_results'):
        assert not answer.get(key)
    assert answer['state']['inquiries'] == previous['inquiries']
    assert answer['state'].get('collateral_seen_ids') == previous.get('collateral_seen_ids')
    view = build_money_ui_view(msg, answer, 0.0, business_rows=answer['business_rows'])
    assert answer['message_analysis']['ordinary_reply'] is True
    assert view['summary_badge'] == '普通应答'
    for key in ('money_collaterals', 'money_rows', 'money_row_links', 'issues', 'pending_question'):
        assert not view.get(key)


@pytest.mark.parametrize('text', [
    '请帮验券：102381201 甲类企业债，102381202 乙类信用债',
    '麻烦核对券 102381201 甲类企业债、102381202 乙类信用债',
])
def test_named_inline_bond_request_uses_each_code_and_its_own_name(text):
    msg = message(1, text)
    assert prepare_context(json.dumps(msg))['fast'] == 'yes'
    result = step(msg)
    assert result['processing_status'] == 'ok'
    assert len(result['collateral_results']) == 1
    entry = result['collateral_results'][0]
    assert entry['kind'] == 'COLLATERAL_REQUEST' and entry['request_kind'] == 'request'
    assert [(b['bond_code'], b['bond_name_raw']) for b in entry['bond_items']] == [
        ('102381201', '甲类企业债'), ('102381202', '乙类信用债')]
    for b in entry['bond_items']:
        assert b['evidence_text'] in text and b['bond_code'] in b['evidence_text']
        assert not b.get('eligibility') and not b.get('discount_ratio')
    assert not result['message_analysis'].get('ordinary_reply')
    assert len(result['money_rows']) == 2


@pytest.mark.parametrize('prefix', ['明天再验券', '不需要验券', '如果验券', '验券记录'])
def test_inline_bonds_do_not_turn_process_or_history_into_a_request(prefix):
    msg = message(1, prefix + '：102381201 甲类企业债，102381202 乙类信用债')
    result = step(msg)
    assert not result.get('deal_results') and not result['state'].get('collateral_records')


def _named_bond_request():
    return step(message(1, '请帮验券：102381201 甲类企业债，102381202 乙类信用债'))['state']


def test_compact_verdict_keeps_parent_names_and_matching_discounts():
    previous = _named_bond_request()
    parent = previous['collateral_records'][0]
    counter = message(2, '102381201 92折通过；102381202 85%通过，折扣0.85', True)
    result = step(counter, previous)
    assert result['processing_status'] == 'ok' and not result['issues']
    assert len(result['state']['collateral_records']) == 1
    record = result['state']['collateral_records'][0]
    assert record['record_id'] == parent['record_id'] and record['reply_complete']
    assert record['source_message_ids'] == ['m1', 'm2']
    assert [(v['bond_name_raw'], v['eligibility'], v['discount_ratio']) for v in record['bond_items']] == [
        ('甲类企业债', '通过', 0.92), ('乙类信用债', '通过', 0.85)]
    assert len(result['money_rows']) == 2
    assert not result.get('deal_results')
    ack = step(message(3, '好的，验券'), result['state'])
    assert ack['message_analysis']['ordinary_reply'] is True
    assert not ack['money_rows'] and not ack['issues'] and not ack['review_flags']
    assert ack['state']['collateral_records'] == result['state']['collateral_records']


@pytest.mark.parametrize('reply,same_side', [
    ('102381201 92折通过，折扣0.87', False),
    ('102381201 92折通过', True),
    ('102381299 92折通过', False),
    ('102381201 92折通过；102381201 80折通过', False),
    ('102381201 92折通过；102381201 92折不通过', False),
])
def test_compact_verdict_cannot_replace_an_unproven_or_conflicting_target(reply, same_side):
    prior = _named_bond_request()
    result = step(message(2, reply, not same_side), prior)
    assert result['state']['collateral_records'] == prior['collateral_records']
    assert result['processing_status'] == 'needs_clarification' and result['issues']
    assert not result.get('deal_results')


def test_compact_verdict_handles_negative_without_creating_an_approval():
    prior = _named_bond_request()
    result = step(message(2, '102381201 92折不通过', True), prior)
    assert all(v.get('eligibility') != '通过' for v in result['state']['collateral_records'][0]['bond_items'])
    assert not result.get('deal_results')


def test_compact_verdict_needs_one_unique_complete_request():
    incoming = message(3, '102381201 92折通过', True)
    missing = step(incoming)
    assert not missing['state'].get('collateral_records') and missing['issues']
    previous = _named_bond_request()
    second = step(message(2, '请验券：102381201 甲类企业债，102381203 丙类企业债'), previous)['state']
    assert len(second['collateral_records']) == 2
    ambiguous = step(incoming, second)
    assert ambiguous['issues'] and ambiguous['state']['collateral_records'] == second['collateral_records']
    explicit = step(dict(incoming, reply_to_message_id='m1'), second)
    assert explicit['state']['collateral_records'][0]['bond_items'][0]['eligibility'] == '通过'
    assert explicit['state']['collateral_records'][1] == second['collateral_records'][1]


def test_composite_market_rate_is_never_ordinary_reply():
    from huaxia.msg_receiver_service import build_money_ui_view

    msg = message(1, '出7D 1.72+1.73-1.74+1.75', True)
    result = step(msg)
    assert not result['message_analysis'].get('ordinary_reply')
    assert result.get('review_flags') and len(result['money_rows']) == 1
    assert build_money_ui_view(msg, result, 0.0)['summary_badge'] != '普通应答'


def test_verification_ack_keeps_explicit_check_result():
    request = message(1, '请验券\n102381201.IB 23甲MTN001 2000', True)
    previous = step(request)['state']
    result = step(message(2, '通过', reply_to_message_id='m1'), previous)
    assert result['state']['collateral_records'][0]['bond_items'][0]['eligibility'] == '通过'


def test_single_rate_has_one_leg_even_with_spurious_account_hints():
    msg = message(2, '出1.85%信用债')
    event = {'event_type': 'quote', 'fields': {'rate_pct': 1.85, 'funding_direction': '出', 'tenor': '7D'},
             'field_sources': {'funding_direction': ['m2'], 'tenor': ['m1'], 'rate_pct': ['m2']}}
    labelled = copy.deepcopy(event)
    labelled['fields']['our_account_raw'] = '信用债'
    labelled['field_sources']['our_account_raw'] = ['m2']
    result = _money_current_events({'events': [labelled, event, copy.deepcopy(event)]}, msg, {})
    assert result['events'] == [event]
    assert 'our_account_raw' in labelled['fields']
    different = copy.deepcopy(event)
    different['fields']['tenor'] = '14D'
    result = _money_current_events({'events': [event, different]}, msg, {})
    assert len(result['events']) == 2
    named = copy.deepcopy(labelled)
    named['fields']['our_account_raw'] = '甲方信用债专户'
    with_name = message(2, '甲方信用债专户出1.85%')
    result = _money_current_events({'events': [named]}, with_name, {})
    assert result['events'][0]['fields']['our_account_raw'] == '甲方信用债专户'
    mixed = _money_current_events({'events': [event, different, labelled]}, msg, {})
    assert mixed['events'] == [event, different]


@pytest.mark.parametrize('selector', ['reply', 'target'])
@pytest.mark.parametrize('evidence', ['quote_id', 'business_quote_id', 'source_message_id'])
def test_explicit_quote_reference_preserves_links_without_reissuing_prices(selector, evidence):
    state = step(message(1, '出7D 5000万 1.81%\n出14D 3000万 1.85%'))['state']
    quote = state['quotes'][0]
    ref = ({'reply_to_message_id': quote['source_message_id']} if selector == 'reply'
           else {'target_quote_id': quote['business_quote_id']})
    msg = message(2, '这档我看看', True, **ref)
    event = {'event_type': 'quote', 'source_message_ids': [quote[evidence], msg['message_id']]}
    routed = _money_current_events({'events': [event]}, msg, state)
    assert routed['events'] == [event]
    # 引用只表示归属，后续价量校验不能凭空生成一档行情。
    assert cg_guard_events(routed['events'], msg, state)[0] == []
    for ids in ([quote[evidence]], [msg['message_id']], [quote[evidence], 'unknown', msg['message_id']]):
        unsupported = {**event, 'source_message_ids': ids}
        assert not _money_current_events({'events': [unsupported]}, msg, state)['events']
    invented = dict(event, fields={'rate_pct': 1.81})
    assert not _money_current_events({'events': [invented]}, msg, state)['events']
    assert not _money_current_events({'events': [event]}, message(2, '这档我看看', True), state)['events']
    if selector == 'target':
        sibling = {**event, 'source_message_ids': [state['quotes'][1]['quote_id'], msg['message_id']]}
        assert not _money_current_events({'events': [sibling]}, msg, state)['events']


@pytest.mark.parametrize('inactive', [
    {'status': 'withdrawn'}, {'status': 'cancelled'}, {'source_text_complete': False},
    {'superseded_by_quote_id': 'replacement'},
])
def test_inactive_quote_cannot_supply_empty_reference(inactive):
    state = step(message(1, '出7D 5000万 1.81%'))['state']
    quote = state['quotes'][0]
    quote.update(inactive)
    msg = message(2, '这笔', True, target_quote_id=quote['business_quote_id'])
    for ref in (quote['quote_id'], quote['business_quote_id'], quote['source_message_id']):
        event = {'event_type': 'quote', 'source_message_ids': [msg['message_id'], ref]}
        assert not _money_current_events({'events': [event]}, msg, state)['events']


@pytest.mark.parametrize('grade', ['', 'AAA'])
def test_confirmed_tenor_and_immediate_repeat_give_one_current_market_leg(grade):
    state = step(message(1, '出7D 1.81%\n出14D 1.82%'))['state']
    question = message(2, '借7D吗', True)
    state = engine.apply_events(question, state, [{'event_type': 'question', 'question_field': 'acceptance'}])['state']
    state = step(message(3, '出7D 1.81%'), state)['state']
    assert len(state['quotes']) == 3
    msg = message(4, f'存单这边出1.81%哈{grade}')
    answer = step(msg, state)
    assert len(answer['quote_results']) == 1
    quote = answer['quote_results'][0]
    assert quote['fields']['tenor'] == '7D' and quote['fields']['rate_pct'] == 1.81
    assert not quote['fields'].get('amount_wan') and not quote['fields'].get('our_account_raw')
    assert quote['field_sources']['tenor']['message_ids'] == ['m2']
    assert quote['field_sources']['rate_pct']['message_ids'] == ['m4']
    assert quote['field_sources']['funding_direction']['message_ids'] == ['m4']
    if grade:
        assert quote['fields']['rating_requirement_raw'] == grade
        assert answer['state']['quotes'][-1]['fields']['rating_requirement_raw'] == grade
    # 上一条有多个期限或与对侧所问期限相反时，不能把同一个报息复制到各档。
    for other in ('出14D 1.81%', '出7D 1.81%\n出14D 1.81%'):
        base = step(message(1, other))['state']
        prior = engine.apply_events(question, base, [{'event_type': 'question', 'question_field': 'acceptance'}])['state']
        later = step(message(3, other), prior)['state']
        assert not any(q['fields'].get('tenor') for q in step(msg, later)['quote_results'])


def test_standalone_collateral_label_never_turns_into_an_account():
    old = step(message(1, OPEN))['state']
    msg = message(2, '政金债')
    pre = prepare_context(json.dumps(msg), json.dumps(old))
    assert pre['fast'] == 'yes'
    result = step(msg, old)
    assert not result.get('changes') and not result.get('deal_results')
    assert result['state']['inquiries'] == old['inquiries']


def test_empty_quote_and_unsupported_identity_are_not_new_business():
    empty = {'event_type': 'quote', 'fields': {}}
    name = message(1, '青禾18号', True)
    assert _money_current_events({'events': [empty]}, name, {})['events'] == []
    state = step(message(1, OPEN))['state']
    unsupported = {'event_type': 'update', 'fields': {'our_account_raw': '我'}}
    valid = {'event_type': 'update', 'fields': {'our_account_raw': '青禾18号'}}
    msg = message(2, '我用青禾18号')
    assert _money_current_events({'events': [unsupported, valid]}, msg, state)['events'] == [valid]


def test_same_turn_amount_conflict_does_not_duplicate_revision():
    msg = message(1, '华夏合盈46号借7D 5000万 1.8%；另写3000万，金额待核')
    opening = {'event_type': 'open', 'fields': dict(our_account_raw='华夏合盈46号', funding_direction='借',
                                                     amount_wan=5000, rate_pct=1.8, tenor='7D')}
    duplicate = {'event_type': 'ambiguous', 'reason': 'CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION'}
    first = engine.apply_events(msg, engine.load_state('{}', msg), [opening])
    repeat = engine.apply_events(msg, engine.load_state('{}', msg), [opening, duplicate])
    reversed_events = engine.apply_events(msg, engine.load_state('{}', msg), [duplicate, opening])
    assert len(first['changes']) == len(repeat['changes']) == 1
    assert first['state'] == repeat['state'] == reversed_events['state']
    inquiry = repeat['state']['inquiries'][0]
    assert inquiry['status'] == 'needs_clarification'
    assert inquiry['fields']['amount_wan'] is None and inquiry['version'] == 1
    assert inquiry['issues'] == ['CONFLICTING_AMOUNT_REQUIRES_CLARIFICATION']
    independent = {'event_type': 'ambiguous', 'reason': 'REFERENCE_AMBIGUOUS'}
    both = engine.apply_events(msg, engine.load_state('{}', msg), [opening, independent])
    revised = both['state']['inquiries'][0]
    assert revised['issues'] == [independent['reason']]
    assert [change['changed_fields']['issues'] for change in revised['history']] == [
        [duplicate['reason']], [independent['reason']],
    ]
    wrong_target = dict(duplicate, target_id='unrelated')
    held = engine.apply_events(msg, engine.load_state('{}', msg), [wrong_target, opening])
    assert held['processing_status'] == 'needs_clarification' and not held['state']['inquiries']


@pytest.mark.parametrize('request_kind', [None, 'request', 'consultation'])
def test_amount_and_collateral_process_words_do_not_create_ticket(request_kind):
    msg = message(1, '3000万，到时再对券', True)
    base = engine.apply_events(msg, engine.load_state('{}', msg), [{'event_type': 'noop'}])
    item = {'kind': 'COLLATERAL_REQUEST', 'bond_items': [], 'evidence_text': msg['raw_text']}
    if request_kind:
        item['request_kind'] = request_kind
    result = attach_collateral(base, msg, model_items=[item])
    assert not result['state']['collateral_records'] and not result['message_items']
    assert not result.get('issues')


@pytest.mark.parametrize('invalid_field', ['counterparty_grade_raw', 'undeclared_key'])
def test_explicit_collateral_request_survives_invalid_adjacent_item(invalid_field):
    msg = message(1, '3000万，请帮忙对券', True)
    base = engine.apply_events(msg, engine.load_state('{}', msg), [{'event_type': 'noop'}])
    valid = {'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request', 'bond_items': [],
             'evidence_text': msg['raw_text']}
    invalid = {**valid, invalid_field: 'AAA'}
    result = attach_collateral(base, msg, model_items=[invalid, valid])
    assert len(result['state']['collateral_records']) == 1
    assert any(issue.get('code') == 'UNKNOWN_ITEM_FIELDS' for issue in result.get('issues', []))


def test_collateral_sequence_word_alone_is_not_a_deferral():
    msg = message(1, '3000万，先对券', True)
    base = engine.apply_events(msg, engine.load_state('{}', msg), [{'event_type': 'noop'}])
    item = dict(kind='COLLATERAL_REQUEST', request_kind='request', evidence_text=msg['raw_text'], bond_items=[])
    result = attach_collateral(base, msg, model_items=[item])
    assert len(result['state']['collateral_records']) == 1
    assert not result['issues']


def test_direction_source_uses_the_actual_quote_and_not_the_amount_question():
    state = step(message(1, '出7D 1.81%\n出14D 1.82%'))['state']
    assert len(state['quotes']) == 2
    question = message(2, '14D 5000万可以吗？', True)
    sources = []
    for ids in (['m1'], ['m1', 'm2'], ['m2']):
        event = {'event_type': 'open', 'fields': {'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000},
                 'field_sources': {'funding_direction': ids, 'tenor': ['m2'], 'amount_wan': ['m2']}}
        result = engine.apply_events(question, state, [event])
        row = result['state']['inquiries'][0]
        assert row['fields']['funding_direction'] == '出'
        assert row['field_sources']['amount_wan']['message_ids'] == ['m2']
        sources.append(row['field_sources']['funding_direction']['message_ids'])
    assert sources == [['m1']] * 3


@pytest.mark.parametrize('kind,grade', [('consultation', None), ('consultation', 'AAA'), ('request', None)])
def test_collateral_request_ignores_only_unset_sibling_schema_fields(kind, grade):
    msg = message(1, '2000万 先对券看看', True)
    base = engine.apply_events(msg, engine.load_state('{}', msg), [{'event_type': 'noop'}])
    item = {'kind': 'COLLATERAL_REQUEST', 'request_kind': kind,
            'counterparty_grade_raw': grade, 'bond_items': [], 'evidence_text': msg['raw_text']}
    result = attach_collateral(base, msg, model_items=[item])
    assert not result['state']['collateral_records'] and not result.get('deal_results')
    assert bool(result.get('issues')) == (kind == 'request' or grade is not None)
    assert 'counterparty_grade_raw' in item


@pytest.mark.parametrize('header', ['两笔资金：', '今日共2笔回购：'])
def test_counted_product_list_creates_independent_inquiries(header):
    msg = message(1, header + '华夏合盈15号出7D 2000万，1.81%；华夏合盈16号出7D 3000万，1.82%')
    result = step(msg)
    assert not result['quote_results'] and not result.get('deal_results')
    assert [i['fields']['our_account_raw'] for i in result['current_results']] == ['华夏合盈15号', '华夏合盈16号']
    after = step(message(2, '华夏合盈16号那笔改为14D'), result['state'])
    assert [i['fields']['tenor'] for i in after['current_results']] == ['7D', '14D']


def test_counted_product_list_never_applies_a_partial_set():
    msg = message(1, '三笔资金：华夏合盈15号出7D 2000万，1.81%；华夏合盈16号出7D 3000万，1.82%')
    result = step(msg)
    assert not result['state']['inquiries'] and not result['state']['quotes']
    assert result['processing_status'] == 'needs_clarification'


def test_multi_rate_answer_uses_question_and_never_imports_old_inventory():
    previous = step(message(1, '出7D 5000万 1.8%\n出14D 5000万 1.8%'))['state']
    question = message(2, '借7D吗', True)
    previous = engine.apply_events(question, previous, [{'event_type': 'question', 'question_field': 'acceptance'}])['state']
    msg = message(3, '1.81% A类\n1.85% B类')
    answer = step(msg, previous)
    assert len(answer['quote_results']) == 2
    for quote in answer['quote_results']:
        fields = quote['fields']
        assert fields['tenor'] == '7D' and fields['funding_direction'] == '出'
        assert fields.get('amount_wan') is None
        assert quote['field_sources']['rate_pct']['message_ids'] == ['m3']
        assert quote['field_sources']['tenor']['message_ids'] == ['m2']
    no_context = step(msg)
    assert not no_context['quote_results'] and not no_context.get('deal_results')


def _single_tier_restatement():
    state = step(message(1, '出7D 5000万 1.8%\n出14D 5000万 1.8%'))['state']
    question = message(2, '借7D吗', True)
    state = engine.apply_events(question, state, [{'event_type': 'question', 'question_field': 'acceptance'}])['state']
    return step(message(3, '1.81% 甲类\n1.85% 乙类'), state)['state']


def test_single_tier_restatement_requires_valid_question_and_same_quote_speaker():
    state = _single_tier_restatement()
    result = step(message(4, '1.81% 甲类'), state)
    quote, = result['quote_results']
    assert quote['fields']['rate_pct'] == 1.81 and quote['fields']['tenor'] == '7D'
    assert quote['fields']['funding_direction'] == '出' and quote['fields'].get('amount_wan') is None
    assert quote['field_sources']['rate_pct']['message_ids'] == ['m4']
    assert quote['field_sources']['tenor']['message_ids'] == ['m2']
    assert [v['event_type'] for v in result['changes']] == ['quote']
    assert not result.get('deal_results') and not result['state']['inquiries']


@pytest.mark.parametrize('body,received', [('1.81% 甲类', True), ('1.87% 甲类', False),
                                           ('1.81% 如果可以', False), ('1.81% 不行', False)])
def test_single_tier_cannot_invent_price_or_link_wrong_speaker(body, received):
    result = step(message(4, body, received), _single_tier_restatement())
    assert not result['quote_results'] and not result.get('deal_results')


def test_intervening_instruction_blocks_single_tier_restatement():
    state = step(message(4, '撤销全部报价'), _single_tier_restatement())['state']
    result = step(message(5, '1.81% 甲类'), state)
    assert not result['quote_results'] and not result.get('deal_results')


def test_direct_rate_reply_still_uses_the_single_offer_without_prior_tiers():
    state = step(message(1, '出7D 5000万 1.8%\n出7D 3000万 1.85%'))['state']
    question = message(2, '利率多少', True)
    state = engine.apply_events(question, state, [{'event_type': 'question', 'question_field': 'rate_pct'}])['state']
    answer = step(message(3, '1.83%'), state)
    quote, = answer['quote_results']
    assert quote['fields']['rate_pct'] == 1.83 and quote['fields']['tenor'] == '7D'
    assert quote['fields'].get('amount_wan') is None


def _restated_account_draft():
    state = step(message(1, '出7D 5000万 1.81%\n出14D 3000万 1.85%'))['state']
    quote = state['quotes'][0]
    item = {'inquiry_id': 'case-i', 'fields': dict(quote['fields']), 'status': 'draft',
            'field_sources': {'rate_pct': {'kind': 'matched_quote', 'message_ids': ['m1'],
                                          'quote_id': quote['quote_id']}}}
    state['inquiries'] = [item]
    state['focus_id'] = item['inquiry_id']
    event = dict(event_type='update', target_id='case-i',
                 fields=dict(our_account_raw='华夏合盈89号', our_trader_raw='甲乙', amount_wan=5000))
    return state, event


def test_single_draft_restated_same_rate_is_current_even_when_model_omits_it():
    state, event = _restated_account_draft()
    incoming = message(2, '7D 5000万 1.81% 发华夏合盈89号 甲乙')
    full = dict(event, fields=dict(event['fields'], rate_pct=1.81))
    actual, = _money_current_events({'events': [event]}, incoming, state)['events']
    expected, = _money_current_events({'events': [full]}, incoming, state)['events']
    assert actual == expected
    assert actual['fields']['rate_pct'] == 1.81
    assert actual['field_sources']['rate_pct'] == ['m2']
    assert 'rate_pct' not in event['fields']


@pytest.mark.parametrize('text', [
    '7D 5000万 发华夏合盈89号 甲乙',
    '7D 6000万 1.81% 发华夏合盈89号 甲乙',
    '7D 5000万 1.82% 发华夏合盈89号 甲乙',
    '7D 5000万 1.81%或1.82% 发华夏合盈89号 甲乙',
    '如果 7D 5000万 1.81% 发华夏合盈89号 甲乙',
    '7D 5000万 1.81% 不发华夏合盈89号 甲乙',
])
def test_draft_account_update_never_promotes_unstated_or_conditional_rates(text):
    state, event = _restated_account_draft()
    result = _money_current_events({'events': [event]}, message(2, text), state)
    assert all('rate_pct' not in ev.get('fields', {}) for ev in result['events'])


@pytest.mark.parametrize('missing', ['quote', 'source', 'unique'])
def test_partial_draft_account_update_needs_one_live_matched_quote(missing):
    state, event = _restated_account_draft()
    if missing == 'quote':
        state['quotes'][0]['status'] = 'withdrawn'
    elif missing == 'source':
        state['sources']['m1']['source_text_complete'] = False
    else:
        state['inquiries'].append(dict(state['inquiries'][0], inquiry_id='case-ii'))
    incoming = message(2, '7D 5000万 1.81% 发华夏合盈89号 甲乙')
    result = _money_current_events({'events': [event]}, incoming, state)
    assert all('rate_pct' not in ev.get('fields', {}) for ev in result['events'])


@pytest.mark.parametrize('rates', ['资金：7天利率1.81%，1.85%', '资金，7天利率1.81%、1.85%'])
def test_same_tenor_multi_rate_continuation_binds_only_direction(rates):
    previous = step(message(1, '出7D 1.75%'))['state']
    assert len(previous['quotes']) == 1
    result = step(message(2, rates), previous)
    quotes = result['quote_results']
    assert not result['state']['inquiries'] and not result['deal_results']
    assert [q['fields']['rate_pct'] for q in quotes] == [1.81, 1.85]
    for q in quotes:
        assert q['fields']['tenor'] == '7D' and q['fields']['funding_direction'] == '出'
        assert not q['fields'].get('amount_wan')
        assert q['field_sources']['tenor']['message_ids'] == ['m2']
        assert 'm1' in q['field_sources']['funding_direction']['message_ids']


@pytest.mark.parametrize('text', ['14天利率1.81%，1.85%', '7天利率1.81%-1.85%', '7天利率1.81%，1.85%可以吗'])
def test_no_unqualified_price_carry_across_term_range_or_question(text):
    previous = step(message(1, '出7D 1.75%'))['state']
    result = step(message(2, text), previous)
    assert not any(q['fields'].get('funding_direction') == '出' for q in result['quote_results'])
    assert not result.get('deal_results')


@pytest.mark.parametrize('lead,verb,local', [
    ('华夏理财，', '出', True), ('华夏合盈46号，', '借', True),
    ('我方华夏理财，', '出', True), ('中诚：华夏理财，', '借', True),
    ('华夏理财，今天', '出', True), ('华夏理财，今天我', '借', False),
    ('华夏理财您好，另起一笔', '出', False), ('华夏理财那笔保持不变，我', '借', False),
    ('华夏理财；', '出', False), ('华夏银行，', '借', False),
    ('@华夏理财，', '借', False), ('给华夏理财，', '出', False),
    ('我方，', '出', False), ('华夏理财您好，', '借', False),
    ('华夏理财老师，', '借', False), ('华夏理财那笔保持不变，', '出', False),
])
def test_direction_subject_shared(lead, verb, local):
    msg = message(1, lead + verb + '7D 5000万 1.8%', True)
    for resolver in (_fb_dir_subject, _am_dir_subject, _target_dir_subject):
        assert resolver(msg['raw_text'], msg) == ('local' if local else 'sender')
    if local:
        assert engine._direction_from_source(msg, 'local') == verb


def test_greeting_then_new_inquiry():
    result = step(message(1, '华夏理财您好，另起一笔出7D 5000万 1.8%', True))
    assert result['state']['inquiries'][0]['fields']['funding_direction'] == '借'


def test_followup_subject_does_not_inherit_a_different_clause():
    prev = step(message(1, '出7D 5000万 1.8%\n出14D 7000万 1.9%', True))['state']
    assert len(prev['quotes']) == 2
    msg = message(2, '华夏理财那笔保持不变，我借7D 5000万', True)
    result = step(msg, prev)
    # 2026-12-23 口径（4afeae7 连续分句执行）：前句“华夏理财那笔保持不变”保留原两档行情不变，
    # 后句“我借7D 5000万”独立按发言人（对手）视角生成新行情（本方方向为“出”，不继承前句“华夏理财”的本方主语或旧价 1.8%）。
    assert result['state']['quotes'][:2] == prev['quotes']
    assert len(result['state']['quotes']) == 3
    added = result['state']['quotes'][2]
    assert added['source_message_id'] == 'm2'
    assert added['fields']['funding_direction'] == '出'
    assert added['fields']['tenor'] == '7D'
    assert added['fields']['amount_wan'] == 5000.0
    assert added['fields']['rate_pct'] is None
    assert not added['fields'].get('our_account_raw')
    assert not result['state']['inquiries']
    assert not result.get('deal_results')
    assert engine._direction_from_source(msg, _target_dir_subject(msg['raw_text'], msg, prev)) == '出'


def test_product_pause_owns_local_account():
    result = step(message(1, '华夏合盈46号，借7D 5000万 1.8%', True))
    fields = result['state']['inquiries'][0]['fields']
    assert fields['funding_direction'] == '借'
    assert fields.get('our_account_raw') == '华夏合盈46号'
    assert not fields.get('counterparty_account_raw')


@pytest.mark.parametrize('lead,body,verb', [
    ('华夏理财，', '出隔夜5000万 1.8%', '出'),
    ('我方华夏理财，', '出隔夜5000万 1.8%', '出'),
    ('中诚：华夏理财，', '借7D 5000万 1.8%', '借'),
    ('华理，今天', '借7D 5000万 1.8%', '借'),
])
def test_paused_institution_keeps_local_market_direction(lead, body, verb):
    result = step(message(1, lead + body, True))
    assert not result['state']['inquiries']
    assert len(result['quote_results']) == 1
    fields = result['quote_results'][0]['fields']
    assert fields['funding_direction'] == verb
    assert fields['amount_wan'] == 5000 and fields['rate_pct'] == 1.8
    assert not fields.get('our_account_raw') and not fields.get('counterparty_account_raw')


@pytest.mark.parametrize('action', ['金额改为3000万', '点你', '金额改为3000万可以吗'])
def test_proposer_cannot_self_confirm(action):
    prev = step(message(2, action), step(message(1, OPEN))['state'])['state']
    msg = message(3, '好的，成交')
    result = step(msg, prev)
    assert result['message_analysis']['ack_resolution']['effect'] == 'proposer_self_ack'
    assert not result.get('deal_results') and not result['state'].get('deals')
    mq = build_repo_mq_messages(result, message=msg, session_id=msg['conversation_id'],
                                deal_condition_rule='oral_required')
    assert all(row['payload']['eventType'] != 'deal.created' for row in mq)


@pytest.mark.parametrize('report', ['成交', 'done', '国利：成交了！', '已成交'])
def test_independent_oral_report_after_applied_edits(report):
    first = step(message(1, OPEN))
    changed_price = step(message(2, '利率改为1.85%', True), first['state'])
    changed_amount = step(message(3, '金额改为3000万', True), changed_price['state'])
    for amended in (changed_price, changed_amount):
        assert len(amended['changes']) == len(amended['business_rows']) == len(amended['money_rows']) == 1
        assert not amended['deal_results']
        assert amended['state']['inquiries'][0]['fields']['rate_pct'] == 1.85
    assert changed_amount['state']['inquiries'][0]['fields']['amount_wan'] == 3000
    msg = message(4, report, True)
    result = step(msg, changed_amount['state'])
    assert len(result['money_rows']) == len(result['business_rows']) == len(result['deal_results']) == 1
    deal = result['deal_results'][0]
    assert deal['confirmation_stage'] == 'oral_done'
    assert deal['fields']['amount_wan'] == 3000 and deal['fields']['rate_pct'] == 1.85
    assert deal['inquiry_id'] == first['state']['inquiries'][0]['inquiry_id']
    mq = build_repo_mq_messages(result, message=msg, session_id=msg['conversation_id'],
                                deal_condition_rule='oral_required')
    assert sum(row['payload']['eventType'] == 'deal.created' for row in mq) == 1
    repeated = step(message(5, 'done', True), result['state'])
    assert not repeated['deal_results'] and len(repeated['state']['deals']) == 1


@pytest.mark.parametrize('previous', ['点你', '金额改为3000万可以吗'])
@pytest.mark.parametrize('words', ['好', '好的，成交', '可以，done', '已成交', 'done', '好的，已成交', '前台已发'])
def test_own_proposal_cannot_be_accepted_by_another_phrase(previous, words):
    prev = step(message(2, previous, True), step(message(1, OPEN))['state'])['state']
    result = step(message(3, words, True), prev)
    assert not result['deal_results'] and not result['state']['deals']
    assert result['state']['inquiries'][0]['fields']['amount_wan'] == 5000


@pytest.mark.parametrize('words', [
    '好', '可以，done', '好的，已成交', '成交，收到', '如果利率没变，成交', '成交吗？',
    '利率OK', '金额可以', '拿', '给你', '点你', '成交吧',
])
def test_only_clear_independent_report_after_own_change(words):
    state = step(message(2, '金额改为3000万', True), step(message(1, OPEN))['state'])['state']
    result = step(message(3, words, True), state)
    assert not result['deal_results'] and not result['state']['deals']
    assert result['state']['inquiries'][0]['fields']['amount_wan'] == 3000


@pytest.mark.parametrize('words', ['成交', 'done', '已成交'])
def test_standalone_report_cannot_inherit_first_of_two_inquiries(words):
    first = step(message(1, OPEN))['state']
    second = step(message(2, '另起一笔华夏合盈43号借14D 7000万 1.9%'), first)['state']
    amended = step(message(3, '第一笔金额改为3000万', True), second)['state']
    assert len(amended['inquiries']) == 2 and amended['inquiries'][0]['fields']['amount_wan'] == 3000
    result = step(message(4, words, True), amended)
    assert not result['deal_results'] and not result['state']['deals']


@pytest.mark.parametrize('words', ['点你', '拿', '要', '给你'])
def test_new_intent_after_other_party_edit_needs_its_own_ack(words):
    prev = step(message(2, '金额改为3000万'), step(message(1, OPEN))['state'])['state']
    fresh = step(message(3, words, True), prev)
    assert not fresh['deal_results']
    assert not step(message(4, '好的', True), fresh['state'])['deal_results']
    confirmed = step(message(4, '好的'), fresh['state'])
    assert len(confirmed['deal_results']) == 1
    assert confirmed['deal_results'][0]['fields']['amount_wan'] == 3000


@pytest.mark.parametrize('mode', ['confirmed_or_oral', 'oral_required', 'four_elements_and_account'])
def test_both_deal_evaluators_require_all_four_terms(mode):
    fields = dict(funding_direction='借', tenor='7D', amount_wan=3000, rate_pct=1.85, our_account_raw='甲户')
    for evaluate in (_eval_repo_deal_condition, evaluate_repo_deal_condition):
        deal = {'confirmation_stage': 'oral_done'}
        assert evaluate({'status': 'draft', 'fields': fields}, deal, rule_mode=mode)
        for missing in ('funding_direction', 'tenor', 'amount_wan', 'rate_pct'):
            incomplete = {**fields, missing: None}
            assert not evaluate({'status': 'confirmed', 'fields': incomplete}, deal, rule_mode=mode)
        assert evaluate({'status': 'confirmed', 'fields': fields}, None, rule_mode=mode) == (mode != 'oral_required')
        no_product = {**fields, 'our_account_raw': None}
        assert evaluate({'status': 'draft', 'fields': no_product}, deal, rule_mode=mode) == (mode != 'four_elements_and_account')


@pytest.mark.parametrize('ack', ['好的，成交', 'done'])
def test_quote_pending_proposal_locks_same_target(ack):
    prev = step(message(2, '金额改为3000万可以吗'), step(message(1, OPEN))['state'])['state']
    result = step(message(3, ack, True, reply_to_message_id='m2'), prev)
    assert result['message_analysis']['ack_resolution']['effect'] == 'deal_confirmed'
    assert len(result['deal_results']) == 1
    assert result['deal_results'][0]['fields']['amount_wan'] == 3000
    assert result['processing_status'] == 'ok'
    assert not result['issues']
    assert result['message_analysis']['target_resolution'] == 'quoted_message'
    assert not any(f.get('code') == 'NEEDS_CLARIFICATION' for f in result['review_flags'])


@pytest.mark.parametrize('selector', [
    {'target_quote_id': 'wrong-id'}, {'target_ordinal': 2}, {'reply_snapshot': {'message_id': 'm1'}},
])
def test_proposal_and_conflicting_selector_cannot_create_deal(selector):
    prev = step(message(2, '金额改为3000万可以吗'), step(message(1, OPEN))['state'])['state']
    result = step(message(3, '好的，成交', True, reply_to_message_id='m2', **selector), prev)
    assert not result.get('deal_results')
    assert result['state']['inquiries'][0]['fields']['amount_wan'] == 5000
    assert result['processing_status'] == 'needs_clarification'


def test_last_unique_amendment_beats_bare_done_ambiguity():
    first = step(message(1, OPEN))['state']
    second = step(message(2, '另起一笔华夏合盈43号借14D 7000万 1.9%'), first)['state']
    assert len(second['inquiries']) == 2
    prev = step(message(3, '第一笔金额改为3000万'), second)['state']
    result = step(message(4, '好的，成交', True), prev)
    assert len(result['deal_results']) == 1
    assert result['deal_results'][0]['inquiry_id'] == first['inquiries'][0]['inquiry_id']
    assert result['state']['inquiries'][1]['fields']['amount_wan'] == 7000


def test_date_is_not_tenor_evidence():
    msg = message(1, '2026年12月21日 借7D 5000万 1.8%')
    assert engine._source_tenors(msg['raw_text']) == {'7D'}
    for invalid in ('12M', '21D'):
        with pytest.raises(engine.ContextError, match='TENOR_NOT_IN_SOURCE'):
            engine._check_field('tenor', invalid, [msg], {}, {}, {})
    assert engine._check_field('tenor', '7D', [msg], {}, {}, {}) == '7D'
    assert engine._source_tenors('借3个月，另借21日') == {'3M', '21D'}


def test_negative_direction():
    assert not _detect_directions('不借出 7D 5000万')
    assert _detect_directions('借出 7D 5000万') == {'出'}


@pytest.mark.parametrize('lead', ['', '7D借5000万\n'])
@pytest.mark.parametrize('issuer', ['融资租赁', '融资担保'])
def test_collateral_issuer_keeps_both_rows(lead, issuer):
    msg = message(1, lead + f'验券\n102381234.IB 23甲{issuer}MTN001 3000\n102381235.IB 23乙MTN002 5000', True)
    candidate = cc_candidate(msg)
    assert sum(len(c.get('bond_items', [])) for c in candidate['items']) == 2
    assert sum(len(c.get('bond_items', [])) for c in step(msg)['collateral_results']) == 2


class FakeES:
    def fuzzy_match(self, payload):
        name = '测试对手银行'
        text = payload['text']
        if name not in text:
            return {'matches': []}
        start = text.index(name)
        return {'matches': [dict(entity_type='institution', text=name, entity_id='bank-A',
                                 short_name=name, start=start, end=start + len(name), score=1.0)]}

    def resolve_corpus_entities(self, *args, **kwargs):
        return {'items': [], 'slots': {}, 'risk_flags': [], 'bond_lookup': {}}


def test_pipeline_no_auto_deal_when_oral_required():
    msg = message(1, OPEN)
    msg.pop('deal_condition_rule')
    pipe = RepoPipeline(deal_condition_rule='oral_required', money_mode='dsl', llm_enabled=False)
    response = pipe.parse({'message': msg}, fuzzy_service=FakeES())
    assert 'deal_condition_rule' not in msg
    assert not response.result.get('deal_results') and not response.state.get('deals')
    assert all(row['payload']['eventType'] != 'deal.created' for row in response.mq_messages)


@pytest.mark.parametrize('lead,accepted', [('华夏合盈46号，', True), ('华夏理财您好，', False)])
def test_assist_direction_evidence_obeys_oral_rule(lead, accepted):
    draft = step(message(1, OPEN))
    inquiry = draft['state']['inquiries'][0]
    inquiry['fields']['funding_direction'] = None
    inquiry['status'] = 'draft'
    rules = RepoRuleOutcome(draft, {}, draft['state'], False, 'offline')
    candidate = {'events': [{'direction_subject': 'local', 'fields': {'funding_direction': '出'}}]}
    pipe = RepoPipeline(deal_condition_rule='oral_required')
    msg = message(2, lead + '出7D 5000万 1.8%', True)
    msg.pop('deal_condition_rule')
    result, state, decisions, _, _ = pipe._arbitrate_llm_result(msg, rules, candidate, policy_mode='assist')
    assert decisions[0]['applied'] is accepted
    assert state['inquiries'][0]['fields']['funding_direction'] == ('出' if accepted else None)
    assert not result['deal_results'] and not state['deals']


def test_vision_assist_sends_config_and_keeps_oral_gate():
    seen = []

    def answer(msg, state, history):
        seen.append(msg.get('deal_condition_rule'))
        draft = step(message(1, OPEN))
        draft.pop('deals_synced', None)
        return draft

    pipe = RepoPipeline(deal_condition_rule='oral_required', money_mode='dsl', llm_enabled=True,
                        policy_mode='assist', llm_client=answer)
    msg = {**message(1, ''), 'content_type': 'image'}
    msg.pop('deal_condition_rule')
    response = pipe.parse({'message': msg, 'options': {'force_llm': True}},
                          image_paths=[{'name': 'synthetic'}], fuzzy_service=FakeES())
    assert seen == ['oral_required']
    assert response.exec_tag.startswith('dify-http:')
    assert len(response.state['inquiries']) == 1
    assert not response.result.get('deal_results') and not response.state.get('deals')
    assert all(row['payload']['eventType'] != 'deal.created' for row in response.mq_messages)


@pytest.mark.parametrize('confirmed', [False, True])
def test_authoritative_ocr_preserves_workflow_decisions(confirmed):
    msg = message(1, OPEN)
    result = step(msg)
    if confirmed:
        intent = step(message(2, '点你'), result['state'])
        result = step(message(3, '好的，成交', True), intent['state'])
    assert len(result.get('deal_results', [])) == int(confirmed)
    result['review_flags'] = [{'code': 'TEST_BUSINESS_HOLD', 'source': 'business'}]
    before = copy.deepcopy(result)
    ocr = {**msg, 'content_type': 'image', 'raw_text': OPEN + ' 对手方测试对手银行'}
    enriched, resolved = enrich_authoritative_ocr_result(result, message=ocr, fuzzy_service=FakeES(), prev_deals=[])
    assert resolved['slots']['counterparty_institution']['entity_id'] == 'bank-A'
    assert result == before
    assert enriched['state']['inquiries'] == before['state']['inquiries']
    assert enriched['state']['deals'] == before['state']['deals']
    assert enriched.get('deal_results') == before.get('deal_results')
    assert enriched['review_flags'] == before['review_flags']
    project_money_workflow_rows(ocr, enriched, es_resolved=enriched['es_entity_recognitions'],
                                fast_path=False, prior_review_flags=enriched['review_flags'])
    assert any('TEST_BUSINESS_HOLD' in row['risk_flags'] for row in enriched['business_rows'])


def test_ocr_removes_only_verified_ref_and_keeps_business_warning():
    msg = message(1, '验券\n102381234.IB 23甲MTN001 3000\n102381235.IB 23乙MTN002 5000', True)
    result = step(msg)
    record_id = result['collateral_results'][0]['record_id']
    verified, missing = [dict(source='bond_identity', code='BOND_IDENTITY_UNRESOLVED',
                              target_ref=f'{record_id}#{i}', reason='待核标的') for i in (1, 2)]
    business = dict(source='business', code='TEST_HOLD', reason='业务核对')
    result['review_flags'] = [verified, missing, business]
    result['es_entity_recognitions'] = {'risk_flags': [verified, missing]}

    class OneBond(FakeES):
        def resolve_corpus_entities(self, *args, **kwargs):
            entity = dict(entity_type='bond', entity_id='B1', short_name='23甲MTN001', code='102381234.IB')
            return dict(items=[entity], slots={}, risk_flags=[verified], bond_lookup={'102381234.IB': entity})

    enriched, es = enrich_authoritative_ocr_result(result, message=msg, fuzzy_service=OneBond())
    assert verified not in enriched['review_flags']
    assert missing in es['risk_flags'] and verified not in es['risk_flags']
    project_money_workflow_rows(msg, enriched, es_resolved=es, fast_path=False,
                                prior_review_flags=enriched['review_flags'])
    assert enriched['review_flags'].count(missing) == enriched['review_flags'].count(business) == 1
    assert verified not in enriched['review_flags']


@pytest.mark.parametrize('has_business_flag', [True, False])
@pytest.mark.parametrize('with_fuzzy', [True, False])
def test_receiver_ocr_flags_match_saved_turn(tmp_path, has_business_flag, with_fuzzy):
    from huaxia.msg_receiver_service import SessionEngineHub
    from huaxia.persistence import UnifiedRelationalStore

    business = dict(source='business', code='TEST_HOLD', reason='业务核对')
    expected = [business] if has_business_flag else []

    class Workflow:
        def parse(self, msg, state, history, **kwargs):
            text = '验券\n102381234.IB 23甲MTN001 3000'
            result = step({**msg, 'raw_text': text, 'content_type': 'text'})
            rid = result['collateral_results'][0]['record_id']
            flag = dict(source='bond_identity', code='BOND_IDENTITY_UNRESOLVED',
                        target_ref=f'{rid}#1', reason='待核标的')
            result['message_analysis']['ocr_text_normalized'] = text
            result['review_flags'] = [flag, *expected]
            result['es_entity_recognitions'] = {'risk_flags': [flag]}
            return result, {'workflow_id': 'local', 'workflow_run_id': 'local-ocr'}

    class OneBond:
        if with_fuzzy:
            fuzzy_match = FakeES.fuzzy_match

        def resolve_corpus_entities(self, *args, **kwargs):
            entity = dict(entity_type='bond', entity_id='B1', short_name='23甲MTN001', code='102381234.IB')
            return dict(items=[entity], slots={}, risk_flags=[], bond_lookup={'102381234.IB': entity})

    store = UnifiedRelationalStore.from_sqlite(':memory:')
    hub = SessionEngineHub(tester_sandbox=True, replay_mode=True, db_store=store, kafka_bootstrap_servers='',
                           journal_path=tmp_path / 'turns.jsonl', es_service=OneBond(), llm_enabled=True,
                           repo_engine_driver='auto', start_background_workers=False)
    try:
        hub._dify_clients['money_market'] = Workflow()
        msg = {**message(1, '', True), 'session_id': 'ocr-local', 'domain': 'money_market',
               'content_type': 'image', 'our_trader_name': '甲', 'counterparty_name': '乙'}
        turn = hub.parse_message(msg)
        _, stored = store.load_tester_turn('money_market', turn['session_id'], turn['message']['message_id'])
        for record in (turn, stored):
            assert record['risk_flags'] == expected
            assert record['engine_result']['review_flags'] == expected
            assert record['parser']['risk_flags'] == expected
            assert record['parser']['review_status'] == ('flagged' if has_business_flag else '')
    finally:
        hub.close()
