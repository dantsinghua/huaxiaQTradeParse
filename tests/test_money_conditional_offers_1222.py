"""私聊同期限多价格、同源报价选择和资金回放结果契约。"""
import copy
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.tester_replay import validate_tester_result
from huaxia.workflow_wire import restore_workflow_object


BOARD = '1.49 7D来不来 单笔5E\n14d 1.51\n7d正常出1.5'
PLEDGE = '出7D 押利率债 1.49\n7D 押信用债 1.52'


def turn(text, step=1, prev=None, direction='received', **extra):
    msg = dict(
        conversation_id='tier-testing', source_account_id='self', conversation_type='single',
        sender_id='other' if direction == 'received' else 'self',
        message_direction=direction, message_id=f'm{step}',
        raw_text=text, message_time=f'2026-12-03T09:52:{step:02d}+08:00',
        content_type='text', source_text_complete=True, deal_condition_rule='oral_required',
        **extra,
    )
    before = (prev or {}).get('state', {})
    packed = prepare_context(json.dumps(msg), json.dumps(before), '[]')
    assert packed['fast'] == 'yes'
    out = restore_workflow_object(json.loads(packed['result_json']), 'result')
    out['state'] = restore_workflow_object(json.loads(packed['state_json']), 'state')
    validate_tester_result('money_market', msg, out, dict(workflow_id='spec', workflow_run_id='run'))
    return out


@pytest.mark.parametrize('direction,side,local', [('sent', 'our', '出'), ('received', 'counter', '借')])
def test_tier_quote_has_three_independent_ids_and_no_fabricated_amounts(direction, side, local):
    res = turn(BOARD, direction=direction)
    quotes = res['quote_results']
    assert len(quotes) == len(res['state']['quotes']) == 3
    ids = [q['quote_id'] for q in quotes]
    assert len(set(ids)) == 3
    assert all(q['independent_offer'] and q['publication'] for q in quotes)
    assert res['state']['message_quote_links']['m1'] == ids
    assert not res['state']['inquiries'] and not res['deal_results']
    assert [q['fields']['funding_direction'] for q in quotes] == [local] * 3
    rows = res['money_rows']
    assert [row['intent'] for row in rows] == ['行情'] * 3
    assert [(row['tenor'], row[f'{side}_rate']) for row in rows] == [('7D', 1.49), ('14D', 1.51), ('7D', 1.50)]
    assert [row.get('ticket_label') for row in rows] == ['单笔≥5亿', None, '单笔<5亿']
    assert all(row.get('our_amount') is None and row.get('counter_amount') is None for row in rows)
    assert [x['quote_id'] for x in res['money_row_links']] == ids
    assert len(res['business_rows']) == 3
    assert all(q['fields']['amount_wan'] is None for q in quotes)
    assert [q['fields'].get('min_ticket_wan') for q in quotes] == [50000, None, None]
    assert [q['fields'].get('max_ticket_exclusive_wan') for q in quotes] == [None, None, 50000]
    repeated = turn(BOARD, prev=res, direction=direction)
    assert repeated['processing_status'] == 'duplicate'
    assert not repeated['money_rows'] and len(repeated['state']['quotes']) == 3


@pytest.mark.parametrize('amount,period,rate,slot', [
    ('4.99亿', '7D', 1.50, 2), ('5E', '7D', 1.49, 0),
    ('5.01亿', '7D', 1.49, 0), ('2亿', '14D', 1.51, 1),
])
@pytest.mark.parametrize('reference', [True, False])
def test_same_tenor_selection_checks_single_ticket_before_inheriting_price(amount, period, rate, slot, reference):
    board = turn(BOARD)
    target = board['quote_results'][slot]['quote_id']
    res = turn(f'{period}我要{amount}', 2, board, 'sent', **({'reply_to_message_id': 'm1'} if reference else {}))
    assert res['processing_status'] == 'ok'
    assert len(res['state']['inquiries']) == 1
    iq = res['state']['inquiries'][0]
    assert iq['fields']['rate_pct'] == rate
    assert iq['source_quote_id'] == target
    assert not res['deal_results']


def test_tier_selection_forbids_contradictory_explicit_slot_and_missing_amount():
    board = turn(BOARD)
    for text, extra in [('7D我要3亿', {'target_ordinal': 1}), ('7D我要', {})]:
        res = turn(text, 2, board, 'sent', reply_to_message_id='m1', **extra)
        assert res['processing_status'] == 'needs_clarification'
        assert not res['state']['inquiries'] and not res['deal_results']
        assert not res['changes']


@pytest.mark.parametrize('ctype,rate,index', [('利率债', 1.49, 0), ('信用债', 1.52, 1)])
def test_collateral_price_is_selected_from_the_matching_leg(ctype, rate, index):
    board = turn(PLEDGE)
    assert [q['fields']['collateral_types'] for q in board['quote_results']] == [['利率债'], ['信用债']]
    res = turn('7D要2亿 押' + ctype, 2, board, 'sent', reply_to_message_id='m1')
    iq, = res['state']['inquiries']
    assert iq['fields']['rate_pct'] == rate
    assert iq['source_quote_id'] == board['quote_results'][index]['quote_id']


def test_no_collateral_selection_on_missing_or_wrong_evidence():
    board = turn(PLEDGE)
    snapshot = copy.deepcopy(board['state']['quotes'])
    for text in ('7D我要2亿', '7D要2亿 押存单'):
        res = turn(text, 2, board, 'sent', reply_to_message_id='m1')
        assert res['processing_status'] == 'needs_clarification'
        assert not res['state']['inquiries'] and not res['deal_results']
        assert res['state']['quotes'] == snapshot


def test_ignored_first_turn_has_replayable_empty_ledger():
    out = turn('请核对这张图片 [/pic/missing.png]')
    assert out['state']['deals'] == []
    assert not out['money_rows'] and not out['deal_results']


def test_crossing_the_threshold_invalidates_the_original_price():
    accepted = turn('7D要2亿', 2, turn(BOARD), 'sent', reply_to_message_id='m1')
    new = turn('金额改为5亿', 3, accepted, 'sent')
    before, = accepted['state']['inquiries']
    after, = new['state']['inquiries']
    # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md §5）：
    # 金额改出原分档条件区间时，候选（amendment_results）显示新金额并清空失效利率、标记 QUOTE_CONDITIONS_UNMET；
    # 原生效询价保持不变，不自动承价也不产生成交。
    assert new['processing_status'] == 'needs_clarification'
    amend, = new['amendment_results']
    assert amend['applied_to_candidate'] is True
    assert amend['candidate_fields']['amount_wan'] == 50000
    assert amend['candidate_fields']['rate_pct'] is None
    assert 'QUOTE_CONDITIONS_UNMET' in amend['issues']
    assert after['inquiry_id'] == before['inquiry_id']
    assert after['fields'] == before['fields']
    assert after['version'] == before['version']
    assert not new['deal_results']


def test_ticket_floor_and_pledge_are_intersected_per_quote():
    result = turn('出7D 押利率债 1.50 单笔2亿\n7D 押信用债 1.52 单笔2亿\n7D 押信用债 正常 1.56')
    assert len(result['quote_results']) == 3
    for phrase, expected in (('7D要3亿 押利率债', 1.50), ('7D要3亿 押信用债', 1.52), ('7D要1亿 押信用债', 1.56)):
        taken = turn(phrase, 2, result, 'sent', reply_to_message_id='m1')
        inquiry, = taken['state']['inquiries']
        assert inquiry['fields']['rate_pct'] == expected
    locked = turn('7D要1亿 押利率债', 2, result, 'sent', reply_to_message_id='m1')
    assert locked['processing_status'] == 'needs_clarification'
    assert not locked['state']['inquiries']


def test_group_and_grade_identities_do_not_leak():
    board = turn('出7D 押AAA 1.48\n7D 押AA+ 1.52')
    assert len(board['quote_results']) == 2
    for grade, rate in [('AAA', 1.48), ('AA+', 1.52)]:
        selected = turn('7D要2亿 押' + grade, 2, board, 'sent', reply_to_message_id='m1')
        inquiry, = selected['state']['inquiries']
        assert inquiry['fields']['rate_pct'] == rate
    assert not turn('7D要2亿 押AA', 2, board, 'sent', reply_to_message_id='m1')['state']['inquiries']


@pytest.mark.parametrize('phrase,amount,rate', [
    ('1.39e+8k 出隔夜1.48', 21900, 1.48), ('1.38e+8000 1.49隔夜出', 21800, 1.49),
    ('1.38e+8000隔夜1.48', 21800, 1.48), ('出隔夜 8000万 1.48%', 8000, 1.48),
])
@pytest.mark.parametrize('ref', [True, False])
def test_new_explicit_tenor_is_not_a_revision_of_the_replied_offer(phrase, amount, rate, ref):
    first = turn('出7D 3000万 1.65%')
    second = turn(phrase, 2, first, **({'reply_to_message_id': 'm1'} if ref else {}))
    old, new = second['state']['quotes']
    assert old['quote_id'] != new['quote_id']
    assert old['fields'] == first['quote_results'][0]['fields']
    assert second['state']['message_quote_links']['m2'] == [new['quote_id']]
    assert new['independent_offer']
    assert (new['fields']['tenor'], new['fields']['amount_wan'], new['fields']['rate_pct']) == ('1D', amount, rate)
    assert not second['deal_results']


def test_cross_tenor_offer_does_not_overwrite_prior_inquiry():
    old = turn('华夏合盈27号借7D 21800万', direction='sent')
    change = turn('1.39e+8k 出隔夜1.48', 2, old, reply_to_message_id='m1')
    assert change['state']['inquiries'][0]['fields'] == old['state']['inquiries'][0]['fields']
    assert change['quote_results'][0]['fields']['tenor'] == '1D'
    assert change['state']['message_quote_links']['m2'] == [change['quote_results'][0]['quote_id']]


@pytest.mark.parametrize('halt', ['不出了', '全部撤回', '取消报价'])
@pytest.mark.parametrize('ref', [True, False])
def test_withdrawn_quotes_cannot_be_used_by_a_later_request(halt, ref):
    entry = turn(BOARD)
    stopped = turn(halt, 2, entry, reply_to_message_id='m1')
    next_turn = turn('借7D 5亿', 3, stopped, 'sent', **({'reply_to_message_id': 'm1'} if ref else {}))
    assert not any(i['fields'].get('rate_pct') is not None for i in next_turn['state']['inquiries'])
    assert not next_turn['deal_results']


def test_pledge_can_include_both_rating_and_bond_type():
    board = turn('出7D 押AAA信用债 1.49\n7D 押AA+信用债 1.51\n14D 1.55')
    result = turn('借7D 3亿 押AAA信用债', 2, board, 'sent')
    assert len(result['state']['quotes']) == 3
    iq, = result['state']['inquiries']
    assert iq['fields']['rate_pct'] == 1.49
    assert iq['source_quote_id'] == board['quote_results'][0]['quote_id']


@pytest.mark.parametrize('phrase,price', [('1.38e+8000 1.59%', 1.59), ('1.38e+8000隔夜1.48', 1.48)])
def test_compound_price_is_a_reply_on_a_compatible_inquiry(phrase, price):
    prior = turn('华夏合盈27号借隔夜 21800万', direction='sent')
    taken = turn(phrase, 2, prior, reply_to_message_id='m1')
    row, = taken['money_rows']
    assert (row['our_amount'], row['our_rate']) == (21800, None)
    assert (row['counter_amount'], row['counter_rate']) == (21800, price)
    assert len(taken['state']['inquiries']) == 1
    assert taken['state']['inquiries'][0]['inquiry_id'] == prior['state']['inquiries'][0]['inquiry_id']
    assert not taken['deal_results']
