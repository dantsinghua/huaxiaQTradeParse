"""资金金额表达式、来源证据与改量生命周期。输入均为合成数据。"""
import json

import pytest

from huaxia import context_amendments as am
from huaxia import context_engine as engine
from huaxia.amount_expression import parse_amount_expression
from huaxia.context_workflow import prepare_context
from huaxia.guard import amount_to_wan
from huaxia.repo_rules import parse_repo
from huaxia.source_evidence import numeric_source_values, verify_repo_source
from huaxia.workflow_wire import restore_workflow_object


def _message(raw, index=1, direction='sent'):
    return dict(raw_text=raw, message_id='m' + str(index), message_direction=direction,
                message_time=f'2026-12-22T10:00:{index:02}+08:00', conversation_type='private',
                conversation_id='amount-synthetic', source_account_id='qa', sender_id=direction)


def _open(count=1):
    state = {}
    for index in range(1, count + 1):
        account = f'华夏合盈{index + 5}号'
        message = _message(f'{account} 出隔夜4000万 利率1.63%', index)
        fields = dict(our_account_raw=account, funding_direction='出', tenor='1D', amount_wan=4000,
                      rate_pct=1.63)
        out = engine.apply_events(message, state or engine.initial_state(message),
                                  [dict(event_type='open', fields=fields)])
        assert out['processing_status'] == 'ok'
        state = am.am_finalize(out, message)['state']
    return state


def _turn(state, raw, index=3, direction='sent'):
    packed = prepare_context(json.dumps(_message(raw, index, direction)), json.dumps(state))
    assert packed['fast'] == 'yes'
    return restore_workflow_object(json.loads(packed['state_json']), 'state'), packed


@pytest.mark.parametrize('raw, total, parts, rate', [
    ('1.38e+8000 1.59%', 21800, [13800, 8000], 1.59),
    ('1.38e+8000隔夜1.48', 21800, [13800, 8000], 1.48),
    ('1.38E＋8,000 隔夜 1.48%', 21800, [13800, 8000], 1.48),
    ('1.39e+8k 出隔夜1.48', 21900, [13900, 8000], 1.48),
    ('1.38e+8000 1.49隔夜出', 21800, [13800, 8000], 1.49),
    ('1e+8000++2.4 隔夜1.48', 42000, [10000, 8000, 24000], 1.48),
    ('1E ＋ 8,000 ＋＋ 2.4 1.59%', 42000, [10000, 8000, 24000], 1.59),
    ('出隔夜 5.24+1.25+10亿', 164900, [52400, 12500, 100000], None),
    ('1.48出隔夜 1.878++0.861+1.538', 42770, [18780, 8610, 15380], 1.48),
])
def test_same_total_and_rate_in_first_report_and_evidence(raw, total, parts, rate):
    assert engine._amounts(raw) == [total]
    assert engine._rates(raw) == ([] if rate is None else [rate])
    assert total in numeric_source_values(raw, 'amount_wan')
    assert numeric_source_values(raw, 'rate_pct') == ([] if rate is None else [rate])
    assert verify_repo_source(dict(amount_wan=total, amount_parts_wan=parts, rate_pct=rate), raw)['issues'] == []
    parsed = parse_repo(raw)
    assert parsed and len(parsed['items']) == 1
    item = parsed['items'][0]
    assert (item['amount_wan'], item['amount_parts_wan'], item.get('rate_pct')) == (total, parts, rate)


@pytest.mark.parametrize('expr,total,parts', [
    ('3,500万', 3500, []), ('3，500.25万元', 3500.25, []), ('3,500.00', 3500, []),
    ('1,234,567.89元', 123.456789, []), ('3.5K', 3500, []), ('3500', 3500, []),
    ('3k+2k', 5000, [3000, 2000]), ('3000万+2000万', 5000, [3000, 2000]),
    ('1e+8000++2.4', 42000, [10000, 8000, 24000]), ('1.38e+8000', 21800, [13800, 8000]),
])
def test_amend_complete_amount_without_changing_rate(expr, total, parts):
    state, response = _turn(_open(), '金额改为' + expr)
    assert response['processing_status'] == 'ok'
    fields = state['inquiries'][0]['fields']
    assert (fields['amount_wan'], fields.get('amount_parts_wan', []), fields['rate_pct']) == (total, parts, 1.63)
    assert state['deals'][0]['fields']['amount_wan'] == total
    assert state['deals'][0]['fields']['rate_pct'] == 1.63


def test_new_allocation_replaces_same_total_then_single_amount_clears_old_parts():
    state, _ = _turn(_open(), '量改为3k+2k')
    state, _ = _turn(state, '改金额为4k+1k', 4)
    assert state['inquiries'][0]['fields']['amount_parts_wan'] == [4000, 1000]
    state, _ = _turn(state, '金额改为6k', 5)
    assert state['inquiries'][0]['fields']['amount_parts_wan'] == []
    assert len(state['deals']) == 1


@pytest.mark.parametrize('raw', [
    '金额改为3,50万', '金额改成1,23,456万', '金额改为0元', '金额改为1e+0万',
    '金额改为2k++', '金额改为1e+-500万', '金额改为2.50，利率1.25', '收款账号尾号改为5566，金额不变',
    '押券面额改成3000万', '票面利率改为2.5%', '质押率改为89%', '产品编号改为3701',
])
def test_unresolved_fields_cannot_be_applied_by_ack(raw):
    state, response = _turn(_open(), raw)
    assert response['processing_status'] == 'needs_clarification'
    state, _ = _turn(state, '好的', 4, 'received')
    fields = state['inquiries'][0]['fields']
    assert (fields['amount_wan'], fields['rate_pct']) == (4000, 1.63)
    assert all((d['fields']['amount_wan'], d['fields']['rate_pct']) == (4000, 1.63) for d in state['deals'])


@pytest.mark.parametrize('raw', ['价改成2，量不变', '天数改为7，金额不变', '价格改为1.85，量不变'])
def test_price_and_days_do_not_become_amounts(raw):
    ops = am.am_operations(_message(raw), vars(engine))
    assert not any(op['field'] == 'amount_wan' for op in ops)
    if '价' in raw:
        assert [op['value'] for op in ops if op['field'] == 'rate_pct'] == [2 if '改成2' in raw else 1.85]
    assert engine._amounts(raw) == []
    assert numeric_source_values(raw, 'amount_wan') == []


@pytest.mark.parametrize('raw', ['清算改为20261223', '起息日改成12.23', '清算改成12.23', '清算改成12.23+1'])
def test_settlement_is_complete_and_excluded_from_money(raw):
    state, _ = _turn(_open(), raw)
    fields = state['inquiries'][0]['fields']
    assert fields['settlement_base_date'] == '2026-12-23'
    assert fields['settlement_speed'] == ('T+1' if '+1' in raw else 'T+0')
    assert (fields['amount_wan'], fields['rate_pct']) == (4000, 1.63)
    assert engine._amounts(raw) == engine._rates(raw) == []


def test_collective_amount_does_not_assign_a_date():
    state, response = _turn(_open(2), '都改金额为1.25')
    assert response['processing_status'] == 'needs_clarification'
    assert len(state['inquiries']) == 2
    for item in state['inquiries']:
        assert not item['fields'].get('settlement_base_date')
        assert item['fields']['amount_wan'] == 4000


@pytest.mark.parametrize('raw,amount,parts', [
    ('都改金额为1.25亿', 12500, []),
    ('都改量为3,500万', 3500, []),
    ('都改金额为3k+2k', 5000, [3000, 2000]),
])
def test_collective_changes_the_specified_amount_only(raw, amount, parts):
    state, response = _turn(_open(2), raw)
    assert response['processing_status'] == 'ok'
    assert len(state['inquiries']) == 2
    for item in state['inquiries']:
        fields = item['fields']
        assert not fields.get('settlement_base_date')
        assert (fields['amount_wan'], fields['rate_pct'], fields.get('amount_parts_wan', [])) == (amount, 1.63, parts)


def test_unverified_parts_cannot_be_attached_by_an_event():
    msg = _message('出隔夜5000万 1.62%')
    event = dict(event_type='open', fields={'amount_wan': 5000}, amount_parts_wan=[2000, 3000])
    result = engine.apply_events(msg, engine.initial_state(msg), [event])
    assert all(not i['fields'].get('amount_parts_wan') for i in result['state']['inquiries'])


def test_composite_rate_without_allocation_evidence_is_not_an_amount():
    raw = '1.63出隔夜 1.75+1.55'
    assert engine._amounts(raw) == []
    assert not numeric_source_values(raw, 'amount_wan')
    assert parse_repo(raw) is None


def test_same_party_confirmation_with_demonstrative_is_blocked():
    state = _open()
    prior = _message('还要吗？', 2, 'received')
    state['sources']['m2'] = prior
    state['last_content'] = dict(message_id='m2', kind='deal_intent',
                                 inquiry_id=state['inquiries'][0]['inquiry_id'])
    response = am.am_ack_resolution({}, _message('好的，这一笔，成交', 3, 'received'),
                                    state, None, vars(engine))
    assert response and response['effect'] == 'proposer_self_ack'


def test_amount_guard_rejects_bad_grouping_and_below_min_part():
    for raw in ('3,50万', '1,23,456万', '1.5亿+0万'):
        with pytest.raises(ValueError):
            amount_to_wan(raw)
    assert amount_to_wan('1.5亿+0.5万') == 15000.5
    assert amount_to_wan('1e+8000++2.4') == 42000


@pytest.mark.parametrize('raw', [
    '金额改为3Kkw', '金额改为1.00', '金额改为1,23,', '金额改为3,,500万',
    '数量改成1e+错误+8k', '量从4500万改成1,500.25万',
])
def test_bad_quantity_or_wrong_old_value_refuses_entire_change(raw):
    state, response = _turn(_open(), raw)
    assert response['processing_status'] == 'needs_clarification'
    fields = state['inquiries'][0]['fields']
    assert (fields['amount_wan'], fields['rate_pct']) == (4000, 1.63)


def test_settlement_does_not_join_the_previous_amount():
    state, response = _turn(_open(), '金额改为1.3e+8000，12.23+0')
    assert response['processing_status'] == 'ok'
    fields = state['inquiries'][0]['fields']
    assert fields['settlement_base_date'] == '2026-12-23'
    assert fields['amount_parts_wan'] == [13000, 8000]
    assert (fields['amount_wan'], fields['rate_pct']) == (21000, 1.63)


def test_unlabelled_decimal_after_sum_is_not_automatically_a_rate():
    raw = '1.38e+8000 1.59'
    assert engine._amounts(raw) == [21800]
    assert engine._rates(raw) == numeric_source_values(raw, 'rate_pct') == []
    parsed = parse_repo(raw)
    assert not parsed or parsed['items'][0].get('rate_pct') is None


@pytest.mark.parametrize('raw, amount, rate', [
    ('询价3000万 1.63%', 3000, 1.63),
    ('询价 1e+8000 1.59%', 18000, 1.59),
    ('整量1.63 出隔夜3000万', 3000, 1.63),
    ('利率2，500万', 500, 2),
    ('利率2，3,500.25万', 3500.25, 2),
    ('收益率2.18，500万', 500, 2.18),
])
def test_field_labels_and_grouping_are_local(raw, amount, rate):
    assert engine._amounts(raw) == [amount]
    assert engine._rates(raw) == [rate]
    assert verify_repo_source(dict(amount_wan=amount, rate_pct=rate), raw)['issues'] == []


def test_amount_must_not_be_silently_rounded_to_fit():
    raw = '1.000000000000000000000000000001万'
    assert engine._amounts(raw) == []
    with pytest.raises(ValueError):
        amount_to_wan(raw)


def test_funding_integer_list_is_a_single_amount_with_parts():
    raw = '出隔夜 2000+3500 1.53%'
    assert engine._amounts(raw) == [5500]
    assert parse_repo(raw)['items'][0]['amount_parts_wan'] == [2000, 3500]


def test_ambiguous_large_and_small_bare_integers_cannot_share_one_trailing_yi():
    raw = '出隔夜 3000+2+5亿'
    assert engine._amounts(raw) == []
    assert parse_repo(raw) is None
    assert engine._amounts('出隔夜 3000万+2亿+5亿') == [73000]


def test_product_digits_do_not_add_an_extra_allocation():
    assert engine._amounts('产品36优先 出隔夜 4000万 1.63%') == [4000]


def test_plus_before_collateral_qualifier_is_not_an_incomplete_sum():
    raw = '出隔夜 1.6亿+押信用债 1.58%'
    assert engine._amounts(raw) == [16000]
    assert not verify_repo_source(dict(amount_wan=16000, rate_pct=1.58), raw)['issues']


def test_threshold_amount_ends_before_basis_point_adjustment():
    raw = '出7天 1.69% 单笔低于2亿+3bp'
    assert engine._amounts(raw) == [20000]
    assert engine._rates(raw) == [1.69]
    fields = dict(rate_pct=1.69, pricing_conditions=[dict(amount_lt_wan=20000, add_bp=3)])
    assert not verify_repo_source(fields, raw)['issues']
    assert engine._amounts('利率1.63+2bp') == []


@pytest.mark.parametrize('raw, total', [
    ('出隔夜3K1.67%', 3000), ('出隔夜3kw1.67％', 3000),
    ('出隔夜0.3E1.67%', 3000), ('出隔夜3000w1.67%', 3000),
    ('出隔夜1k+2k1.67%', 3000),
])
def test_explicit_percent_can_touch_the_amount_unit(raw, total):
    assert engine._amounts(raw) == [total]
    assert engine._rates(raw) == [1.67]
    assert not verify_repo_source(dict(amount_wan=total, rate_pct=1.67), raw)['issues']
    assert verify_repo_source(dict(amount_wan=total + 1, rate_pct=1.67), raw)['issues']


def test_glued_unlabelled_numbers_do_not_gain_amount_evidence():
    assert engine._amounts('1e5') == []
    assert engine._amounts('3k2k') == []


def test_nonpositive_amount_and_rate_are_pending_together():
    state, result = _turn(_open(), '金额改为0万，利率改为1.95%')
    assert result['processing_status'] == 'needs_clarification'
    assert state['blocked_inquiries']
    assert state['inquiries'][0]['fields']['rate_pct'] == 1.63
    state, _ = _turn(state, '好的', 4, 'received')
    assert state['inquiries'][0]['fields']['rate_pct'] == 1.63


@pytest.mark.parametrize('raw,value', [('1.25个亿', 12500), ('1千万元', 1000)])
def test_common_spot_unit_suffixes(raw, value):
    assert parse_amount_expression(raw, domain='spot') == (value, [value])


@pytest.mark.parametrize('raw, field, value', [
    ('押券面额改成3000万', 'amount_wan', 3000),
    ('票面利率改为2.5%', 'rate_pct', 2.5),
    ('金额改为1.3e+8000', 'amount_wan', 13000),
])
def test_legacy_pending_proposal_requires_amount_and_rate_evidence(raw, field, value):
    state = _open()
    inquiry = state['inquiries'][0]
    state['sources']['m2'] = _message(raw, 2, 'received')
    state['last_content'] = dict(message_id='m2', kind='proposal', inquiry_id=inquiry['inquiry_id'],
                                 terms={field: value}, proposer_direction='received', proposer_id='received')
    resolution = am.am_ack_resolution({}, _message('好的', 3), state, None, vars(engine))
    assert resolution['effect'] == 'target_held'
    assert (inquiry['fields']['amount_wan'], inquiry['fields']['rate_pct']) == (4000, 1.63)


def test_confirmed_proposal_uses_original_parts():
    state = _open()
    state, _ = _turn(state, '金额改为3k+2k可以吗？', 2, 'received')
    assert state['inquiries'][0]['fields']['amount_wan'] == 4000
    state, _ = _turn(state, '好的', 3)
    fields = state['inquiries'][0]['fields']
    assert (fields['amount_wan'], fields['amount_parts_wan'], fields['rate_pct']) == (5000, [3000, 2000], 1.63)
