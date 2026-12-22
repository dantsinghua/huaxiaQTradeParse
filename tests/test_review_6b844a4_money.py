"""审查报告 6b844a4 资金项回归：整组确认门闩、局部例外、单笔清算、双户归属、改户防回退、
OCR 风险投影、押券行、应答成交、否定方向和正则线性时间。"""
import copy
import json
import time

import pytest

from huaxia import context_engine as ce
from huaxia.context_amendments import _AM_ALL, _AM_ALL_SETTLEMENT, am_account_role_supported
from huaxia.context_collateral import CC_BOND_ROW, CC_FUNDING, cc_candidate
from huaxia.context_engine import _direction_from_source
from huaxia.context_fast_rules import context_fast_events
from huaxia.context_guards import cg_partial_exception, cg_target_selector
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.guard import _detect_directions
from huaxia.quote_conditions import qc_rules
from huaxia.repo_parser.ocr_projection import complete_ocr_rows
from huaxia.repo_parser.rules import sync_repo_deals
from huaxia.workflow_candidates import _query_spans
from huaxia.workflow_wire import loads_workflow_object


def step(turn, text, previous=None, *, received=False, **extra):
    msg = dict(message_id=f'm{turn}', source_account_id='self', conversation_id='funds-review',
               message_direction='received' if received else 'sent', sender_id='peer' if received else 'ours',
               message_time=f'2026-12-31T09:0{turn}:00+08:00', raw_text=text, source_text_complete=True,
               content_type='text', conversation_type='private', deal_condition_rule='oral_required')
    msg.update(extra)
    out = prepare_context(json.dumps(msg), json.dumps(previous or {}))
    if out['fast'] != 'yes':
        out = contextual_result('{"events":[]}', out['message_json'], out['state_json'],
                                out['master_data_json'], out['security_base_state_json'])
    result = loads_workflow_object(out['result_json'], 'result')
    result['state'] = loads_workflow_object(out['state_json'], 'state')
    return result


def pair():
    first = step(1, '华夏合盈46号出7D 5000万 1.80%')['state']
    state = step(2, '另起一笔华夏合盈43号出14D 7000万 1.70%', first)['state']
    assert len(state['inquiries']) == 2 and not state.get('deals')
    return state


def single():
    return step(1, '华夏合盈46号出7D 5000万 1.80%')['state']


def fields(state):
    return [i['fields'] for i in state['inquiries']]


# ---------------------------------------------------------------- P0-3
@pytest.mark.parametrize('words', ['好的，全部成交', '可以，全部成交', 'OK，都成交', '好的 全部成交', '嗯，all done'])
def test_p0_3_ack_prefixed_group_confirmation_from_proposer_is_refused(words):
    prior = pair()
    result = step(3, words, prior)
    assert not result.get('deal_results') and not result['state'].get('deals')
    ack = (result.get('message_analysis') or {}).get('ack_resolution') or {}
    assert ack.get('effect') == 'proposer_self_ack'


@pytest.mark.parametrize('received', [False, True])
def test_p0_3_ack_prefixed_group_confirmation_in_group_chat_is_refused(received):
    prior = pair()
    result = step(3, '好的，全部成交', prior, received=received, conversation_type='group')
    assert not result.get('deal_results') and not result['state'].get('deals')


@pytest.mark.parametrize('words', ['好的，全部成交', '可以，全部成交', 'OK，都成交'])
def test_p0_3_ack_prefixed_group_confirmation_from_other_side_confirms_both(words):
    prior = pair()
    result = step(3, words, prior, received=True)
    assert len(result['deal_results']) == 2
    assert all(d['confirmation_stage'] == 'oral_done' for d in result['deal_results'])


def test_p0_3_ledger_never_books_collective_wording_without_collective_gate():
    prior = pair()
    msg = dict(message_id='m3', source_account_id='self', conversation_id='funds-review', message_direction='received',
               sender_id='peer', message_time='2026-12-31T09:03:00+08:00', raw_text='好的，全部成交',
               source_text_complete=True, content_type='text', conversation_type='private')
    out = ce.apply_events(msg, prior, [{'event_type': 'noop'}])
    assert sync_repo_deals(out['state'], out, msg, deal_condition_rule='oral_required') == []
    assert not out['state'].get('deals')


# ---------------------------------------------------------------- P0-4
@pytest.mark.parametrize('words,received', [
    ('除了第一笔，都成交', True), ('除了第一笔，都改为1.9%', False), ('除了刚才那笔，全部成交', True),
    ('除了华夏合盈46号，都成交', True), ('其余都成交', True), ('这两笔其中一笔改量3000万', False),
    ('除第一笔外都清算改为明天+0', False), ('除了第二笔都成交', True),
])
def test_p0_4_partial_exception_never_hits_excluded_or_any_record(words, received):
    prior = pair()
    result = step(3, words, prior, received=received)
    assert not result.get('deal_results') and not result['state'].get('deals')
    assert fields(result['state']) == fields(prior)
    assert result['processing_status'] == 'needs_clarification'


def test_p0_4_keep_clause_is_not_a_partial_exception():
    assert not cg_partial_exception('第一笔改为1.95%，其他都不变')
    assert not cg_partial_exception('第一笔改为1.95%，其余按原来的')
    prior = pair()
    result = step(3, '第一笔改为1.95%，其他都不变', prior)
    assert [f['rate_pct'] for f in fields(result['state'])] == [1.95, 1.70]


def test_p0_4_target_selector_ignores_excluded_ordinals_and_accounts():
    assert '第一笔' not in cg_target_selector('除了第一笔，第二笔改为1.9%')
    assert '华夏合盈46号' not in cg_target_selector('除了华夏合盈46号都改为1.9%')


# ---------------------------------------------------------------- P0-6
@pytest.mark.parametrize('words,speed,raw,basis', [
    ('清算改为明天+0', 'T+0', '明天+0', '2027-01-01'), ('清算改为今天+1', 'T+1', '今天+1', '2026-12-31'),
    ('改清算T+1', 'T+1', 'T+1', '2026-12-31'), ('清算改为明天+1', 'T+1', '明天+1', '2027-01-01'),
])
def test_p0_6_single_settlement_uses_group_basis_and_speed(words, speed, raw, basis):
    result = step(2, words, single())
    f = result['state']['inquiries'][0]['fields']
    assert (f['settlement_speed'], f['settlement_raw'], f['settlement_base_date']) == (speed, raw, basis)


def test_p0_6_single_settlement_updates_existing_deal_on_same_number():
    booked = step(2, '成交', single(), received=True)
    assert len(booked['state']['deals']) == 1
    result = step(3, '清算改为明天+0', booked['state'])
    deal = result['state']['deals'][0]
    assert deal['deal_id'] == booked['state']['deals'][0]['deal_id']
    f = deal['fields']
    assert (f['settlement_speed'], f['settlement_raw'], f['settlement_base_date']) == ('T+0', '明天+0', '2027-01-01')


# ---------------------------------------------------------------- P1-7
def _fast(text, direction='received'):
    msg = dict(message_id='f1', source_account_id='self', conversation_id='fast-review', message_direction=direction,
               sender_id='peer' if direction == 'received' else 'ours', message_time='2026-12-31T09:00:00+08:00',
               raw_text=text, source_text_complete=True, content_type='text', conversation_type='private')
    return msg, context_fast_events(msg, ce.initial_state(msg), vars(ce))


def _plan_queries(msg):
    return [word for kind, _, word in _query_spans(msg['raw_text'], 'money_market', msg) if kind == 'plan']


TERMS = '\n方向：借\n金额：2kw\n期限：7D\n利率：1.62'


def test_p1_7_relay_template_agrees_between_fast_terms_and_candidates():
    msg, events = _fast('本方账户：华夏合盈1号\n对手账户：中银理财2号' + TERMS)
    assert events and events[0]['direction_subject'] == 'local'
    assert events[0]['fields']['our_account_raw'] == '华夏合盈1号'
    assert events[0]['fields']['funding_direction'] == '借'
    assert _plan_queries(msg) == ['华夏合盈1号']


def test_p1_7_same_tier_paired_labels_swap_accounts_with_direction():
    msg, events = _fast('本方账户：晨星产品一号\n对手账户：远帆产品二号' + TERMS)
    assert events and events[0]['fields']['funding_direction'] == '出'
    assert events[0]['fields']['our_account_raw'] == '远帆产品二号'
    assert events[0]['fields']['counterparty_account_raw'] == '晨星产品一号'
    assert _plan_queries(msg) == ['远帆产品二号']


def test_p1_7_two_own_accounts_or_unproven_single_side_defer():
    assert _fast('本方账户：华夏合盈1号\n对手账户：华夏合盈2号' + TERMS)[1] is None
    assert _fast('本方账户：晨星产品一号' + TERMS)[1] is None


@pytest.mark.parametrize('label', ['贵司户', '你方专户', '贵方户', '贵司的产品户'])
def test_p1_7_receiver_labels_are_split_and_attributed(label):
    msg = dict(message_direction='received', raw_text=f'本方户：华夏合盈2号 {label}：云杉试验1号', conversation_type='single')
    assert _plan_queries(msg) == ['云杉试验1号']
    record = {'fields': {'funding_direction': '借'}}
    assert am_account_role_supported('our_account_raw', '云杉试验1号', msg, record)
    assert am_account_role_supported('counterparty_account_raw', '华夏合盈2号', msg, record)


# ---------------------------------------------------------------- P1-8
def test_p1_8_account_change_keeps_new_value_and_drops_old_key():
    from huaxia.repo_parser.fuzzy_enrichment import _MoneyMasterSnapshot, enrich_repo_result_with_fuzzy_entities
    text = '本方户华夏合盈46号改为未知新户99号'
    msg = {'raw_text': text, 'message_id': 'm', 'message_direction': 'sent'}
    q = dict(inquiry_id='iq', status='confirmed', updated_message_id='m', fields={
        'our_account_raw': '未知新户99号', 'tenor': '7D', 'amount_wan': 3200, 'rate_pct': 1.56,
        'funding_direction': '出'},
        field_sources={'our_account_raw': {'kind': 'explicit_amendment', 'message_ids': ['m']}})
    current = dict(current_results=[q], state={'inquiries': [q]})
    old = dict(entity_type='plan', entity_id='plan-OLD', primary_key='OLD', code='OLD', text='华夏合盈46号',
               raw_mention='华夏合盈46号', full_name='华夏合盈46号', short_name='华夏合盈46号', match_status='matched',
               match_stage='exact', score=1.0, start=text.index('华夏合盈46号'), end=text.index('华夏合盈46号') + 7)
    _, resolved = enrich_repo_result_with_fuzzy_entities(
        current, message=msg, fuzzy_service=_MoneyMasterSnapshot({'fuzzy_matches': [old]}, msg))
    assert q['fields']['our_account_raw'] == '未知新户99号'
    assert (resolved.get('slots', {}).get('our_account') or {}).get('primary_key') != 'OLD'


# ---------------------------------------------------------------- P1-9
@pytest.mark.parametrize('code', ['BOND_IDENTITY_CONFLICT', 'BOND_MULTIPLE_MATCHES'])
def test_p1_9_post_es_high_risk_reaches_linked_row(code):
    result = {'state': {'inquiries': []}, 'business_rows': [], 'deal_results': [], 'review_flags': [],
              'collateral_results': [{'record_id': 'col', 'bond_items': [{'bond_name_raw': '25联测01'}]}],
              'money_rows': [{'bond_name': '25联测01', 'bond_code': '', '_risk': '旧风险'}],
              'money_row_links': [{'collateral_id': 'col'}]}
    flag = {'source': 'bond_identity', 'code': code, 'target_ref': 'col#1', 'reason': '高风险，主数据核对不一致'}
    complete_ocr_rows(result, {'risk_flags': [flag], 'bond_lookup': {}})
    assert result['money_rows'][0]['_risk'] == '旧风险 / 高风险，主数据核对不一致'
    assert flag in result['review_flags']


# ---------------------------------------------------------------- P1-10
@pytest.mark.parametrize('row', [
    '102480001,24交投融资MTN001,通过', '102480001|24交投融资MTN001|通过', '102480001\t24交投融资MTN001\t通过',
    '24交投融资MTN001 通过', '24交投融资MTN001 不通过',
])
def test_p1_10_bond_rows_with_funding_words_are_kept(row):
    text = '验券结果\n' + row + '\n7D融资报价1.8%'
    msg = {'message_id': 'c1', 'raw_text': text, 'message_direction': 'received'}
    candidate = cc_candidate(msg, {})
    assert candidate is not None
    bonds = [b for item in candidate['items'] for b in item.get('bond_items') or []]
    assert [b.get('bond_name_raw') for b in bonds] == ['24交投融资MTN001']
    assert bonds[0].get('eligibility') == ('不通过' if '不通过' in row else '通过')


@pytest.mark.parametrize('row', [
    '102480001，24交投融资MTN001，票面利率2.5%，通过', '102480001|24交投融资MTN001|票面利率:2.5%',
    '24交投融资MTN001 票面利率:2.5%', '24华润融资债 不通过', '24电投融资CP001,通过', '23国开10 报价参考',
])
def test_p1_10_funding_filter_exempts_bond_rows(row):
    assert CC_BOND_ROW.search(row) and CC_FUNDING.search(row)


@pytest.mark.parametrize('line', ['7D融资报价1.8%', '融资利率2.5%', '出隔夜 5000万 1.8%', '10亿融资报价25',
                                  '50笔融资报价12', '14D融资 5000万'])
def test_p1_10_standalone_funding_clause_is_still_removed(line):
    assert not CC_BOND_ROW.search(line)


# ---------------------------------------------------------------- P2-7
@pytest.mark.parametrize('words', ['可以，done', 'OK，成交', '好的，成交', '行，done'])
def test_p2_7_ack_deal_with_several_open_inquiries_is_held(words):
    prior = pair()
    result = step(3, words, prior, received=True)
    assert not result.get('deal_results')
    assert result['processing_status'] == 'needs_clarification'


def test_p2_7_this_one_done_cannot_self_confirm_own_deal_intent():
    offered = step(2, '给你', single())
    assert offered['state']['last_content']['kind'] == 'deal_intent'
    own = step(3, '这笔，成交', offered['state'])
    assert not own.get('deal_results')
    assert own['message_analysis']['ack_resolution']['effect'] == 'proposer_self_ack'
    other = step(3, '这笔，成交', offered['state'], received=True)
    assert len(other['deal_results']) == 1


# ---------------------------------------------------------------- P2-8
@pytest.mark.parametrize('text', ['不融出', '不融入', '不融出隔夜', '我们不融出 7D', '没融出', '未融入'])
def test_p2_8_negated_financing_is_not_a_direction(text):
    assert not _detect_directions(text)
    for side in ('sent', 'received'):
        assert _direction_from_source({'raw_text': text, 'message_direction': side}, 'sender') is None


def test_p2_8_positive_financing_still_has_direction():
    assert _detect_directions('融出隔夜') == {'出'} and _detect_directions('融入7D') == {'借'}
    assert _direction_from_source({'raw_text': '融出隔夜', 'message_direction': 'sent'}, 'sender') == '出'


# ---------------------------------------------------------------- P2-9
def _elapsed(fn, text):
    start = time.perf_counter()
    fn(text)
    return time.perf_counter() - start


@pytest.mark.parametrize('fn,text', [
    (_AM_ALL_SETTLEMENT.fullmatch, '清算' + ' ' * 20000 + 'x'), (_AM_ALL_SETTLEMENT.fullmatch, ' ' * 20000 + 'x'),
    (_AM_ALL.fullmatch, '都' + ' ' * 20000 + '\nx'), (_AM_ALL.fullmatch, ' ' * 20000 + 'x'),
    (qc_rules, ' ' * 20000 + 'x'), (qc_rules, '1' * 20000), (qc_rules, '单笔' + ' ' * 20000),
    (qc_rules, '5000' + ' ' * 20000 + 'x'),
])
def test_p2_9_patterns_are_linear(fn, text):
    assert _elapsed(fn, text) < 0.5


def test_p2_9_condition_rules_still_parse():
    rules, rewritten = qc_rules('单笔5000万以上1.85%，5000万以下+5bp')
    assert [r.get('rate_pct') or r.get('add_bp') for r in rules] == [1.85, 5.0]
    assert rewritten == '单笔5000万以上1.85%，单笔低于5000万+5bp'


# ---------------------------------------------------------------- P1-13（后端业务视图）
def test_p1_13_business_view_never_fabricates_settlement_speed():
    from huaxia.repo_parser.business_view import build_repo_business_rows
    msg = {'message_id': 'm9', 'raw_text': 'x', 'message_direction': 'sent'}
    base = {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.8, 'amount_wan': 5000, 'our_account_raw': '华夏合盈46号'}
    result = {'message_id': 'm9', 'changes': [], 'state': {'inquiries': []},
              'deal_results': [{'deal_id': 'rd-1', 'inquiry_id': 'i-1', 'status': 'confirmed', 'version': 1,
                                'fields': dict(base)},
                               {'deal_id': 'rd-2', 'inquiry_id': 'i-2', 'status': 'confirmed', 'version': 1,
                                'fields': dict(base, settlement_speed='T+0', settlement_raw='明天+0',
                                               settlement_base_date='2027-01-01')}],
              'quote_results': [{'quote_id': 'q-1', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.8}},
                                {'quote_id': 'q-2', 'fields': {'funding_direction': '出', 'tenor': '7D', 'rate_pct': 1.8,
                                                               'settlement_speed': 'T+1', 'settlement_raw': '今天+1',
                                                               'settlement_base_date': '2026-12-31'}}]}
    rows = build_repo_business_rows(result, message=msg)
    deals = [r for r in rows if r['intent_category'] == '成交']
    quotes = [r for r in rows if r['intent_category'] == '行情']
    assert deals[0]['settlement_speed'] == '' and 'settlement_raw' not in deals[0]
    assert (deals[1]['settlement_speed'], deals[1]['settlement_raw'], deals[1]['settlement_base_date']) == (
        'T+0', '明天+0', '2027-01-01')
    assert quotes[0]['settlement_speed'] == '' and 'settlement_raw' not in quotes[0]
    assert (quotes[1]['settlement_speed'], quotes[1]['settlement_raw'], quotes[1]['settlement_base_date']) == (
        'T+1', '今天+1', '2026-12-31')


# ---------------------------------------------------------------- P2-10
def test_p2_10_other_side_interjection_does_not_make_it_the_proposer():
    held = step(3, '稍等我看一下后台', pair(), received=True)['state']
    result = step(4, '全部成交', held, received=True)
    assert len(result['deal_results']) == 2
    assert result['message_analysis']['ack_resolution']['effect'] == 'deal_confirmed'


def test_p2_10_own_interjection_still_blocks_own_group_confirmation():
    held = step(3, '稍等我看一下后台', pair())['state']
    result = step(4, '全部成交', held)
    assert not result.get('deal_results')
    assert result['message_analysis']['ack_resolution']['effect'] == 'proposer_self_ack'
