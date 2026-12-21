"""合成的私聊盘口追问、在谈询价切换与复述承量。"""
import json

import pytest

from huaxia.identity import classify_institution_tier, matches_own_org_alias
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _turn(n, text, wire='{}', *, sent=False, day=21, **extra):
    m = dict(conversation_id='quote-chains', conversation_type='single', message_id=f'r{n}',
             source_account_id='local', sender_id='local' if sent else 'peer', counterparty_id='peer',
             our_trader_name='甲', counterparty_name='乙', message_direction='sent' if sent else 'received',
             message_time=f'2026-12-{day}T10:00:{n:02d}+08:00', raw_text=text, llm_enabled=False)
    m.update(extra)
    output = prepare_spot_context(json.dumps(m), wire)
    return (loads_workflow_object(output['result_json'], 'result'), output['state_json'],
            loads_workflow_object(output['state_json'], 'state'))


def _several():
    _, w, _ = _turn(1, '25青台01 2.48 bid', sent=True)
    _, w, _ = _turn(2, '93D 182992.SH 25青台01 2.48/2.45 --/3400', w)
    _, w, _ = _turn(3, '我问问', w)
    _, w, s = _turn(4, 'OFR 182991.SH 25云岭02 2.32 1800', w)
    other, actual = s['inquiries']
    assert other.get('has_pending_ask') and actual['fields']['counter_yield_pct'] == 2.32
    return w, actual, other


@pytest.mark.parametrize('ask', ['32可以点吗', '32可以点吗 老板', '32能点吗，老板', '32可以点嘛',
                                 '老板，2.32可否点？', '32能不能点', '32可以点不'])
@pytest.mark.parametrize('reply', ['点了', '好的', '可以', '成交'])
def test_priced_question_constrains_both_acceptance_and_the_following_deal(ask, reply):
    w, a, b = _several()
    q, w, state = _turn(5, ask, w)
    assert not q['deal_results'] and state['inquiries'] == [b, a]
    response, w, state = _turn(6, reply, w, sent=True)
    assert response['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    assert state['inquiries'][0] == b
    if reply != '成交':
        assert not response['deal_results']
        assert state['inquiries'][1]['status'] == 'matched'
        response, _, state = _turn(7, 'done', w)
    deal, = response['deal_results']
    assert deal['inquiry_id'] == a['inquiry_id']
    assert (deal['fields']['yield_pct'], deal['fields']['volume_wan']) == (2.32, 1800)
    assert state['inquiries'][0] == b


@pytest.mark.parametrize('answer', ['点了', '好的', '成交', 'done'])
def test_different_or_unresolved_asked_price_never_falls_back_to_another_bond(answer):
    w, a, b = _several()
    _, w, _ = _turn(5, '33可以点吗 老板', w)
    blocked, w, state = _turn(6, answer, w, sent=True)
    assert state['inquiries'] == [b, a] and not blocked['deal_results']
    assert blocked['issues'] and not blocked['message_analysis']['target_inquiry_ids']
    follow, _, state = _turn(7, 'done', w)
    assert state['inquiries'] == [b, a] and not follow['deal_results']


@pytest.mark.parametrize('amount', [900, 1400, 1900, 6100])
@pytest.mark.parametrize('sent', [True, False])
def test_capped_echo_amount_uses_last_size_even_above_initial_counter_demand(amount, sent):
    _, w, _ = _turn(1, '182991.SH 25云岭02 2.31 ofr 5600万', sent=True)
    _, w, _ = _turn(2, '182991.SH 25云岭02 OFR 2.31 1400万', w)
    _, w, _ = _turn(3, f'要{amount}万', w)
    result, _, _ = _turn(4, 'done', w, sent=sent)
    if amount <= 5600:
        deal, = result['deal_results']
        assert deal['fields']['volume_wan'] == amount
    else:
        assert not result['deal_results']
        assert any(x['code'] == 'DEAL_VOLUME_CONFLICT' for x in result['issues'])
    excess, _, _ = _turn(4, f'成交{amount+100}万', w, sent=sent)
    assert not excess['deal_results'] and any(x['code'] == 'DEAL_VOLUME_CONFLICT' for x in excess['issues'])


@pytest.mark.parametrize('custodian', ['华夏银行托管-', '华夏银行股份有限公司托管—', '华夏银行 托管 / '])
def test_custody_prefix_is_external_but_the_named_product_is_our_account(custodian):
    account = custodian + '华夏理财清溪1号'
    assert classify_institution_tier(account) == 2
    assert matches_own_org_alias(account)
    for external in ('华夏银行理财1号', '华夏基金专户', '华夏久盈2号', '招商信诺资管', '华夏', '清溪1号'):
        assert classify_institution_tier(custodian + external) == 0


@pytest.mark.parametrize('source', ['sent', 'received'])
@pytest.mark.parametrize('fragment', ['上一笔改量为1100万', '改清算明天+0', '1100', '2.19', '给我吧', '成交'])
def test_unreferenced_fragment_never_borrows_yesterdays_only_security(source, fragment):
    _, w, before = _turn(1, '182991.SH 25云岭02 2.31 ofr 5600万', sent=source == 'sent')
    r, w, after = _turn(2, fragment, w, sent=True, day=22)
    assert not r['business_rows'] and not r['deal_results'] and not r['quote_results']
    assert len(after['inquiries']) == len(before['inquiries'])
    assert all(item['status'] == 'expired' for item in after['inquiries'])
    current, w, after = _turn(3, '182991.SH 25云岭02 2.28 bid 900万', w, day=22, sent=True)
    assert len(after['inquiries']) == len(before['inquiries']) + 1
    fresh = after['inquiries'][-1]
    assert fresh['created_message_id'] == 'r3'
    assert fresh['fields']['yield_pct'] == 2.28 and fresh['fields']['volume_wan'] == 900
    assert not fresh['fields']['counter_yield_pct'] and not fresh['fields']['counter_volume_wan']
    assert current['message_analysis']['target_inquiry_ids'] == [fresh['inquiry_id']]


def test_same_price_on_two_different_bonds_does_not_arbitrarily_select_a_priced_question_target():
    _, w, _ = _turn(1, 'OFR 182992.SH 25青台01 2.32 3300')
    _, w, before = _turn(2, 'OFR 182991.SH 25云岭02 2.32 1800', w)
    _, w, _ = _turn(3, '32可以点吗', w)
    r, _, after = _turn(4, '成交', w, sent=True)
    assert not r['deal_results'] and r['issues']
    assert before['inquiries'] == after['inquiries']


def test_named_order_wins_over_stale_price_question():
    w, a, b = _several()
    _, w, _ = _turn(5, '33可以点吗', w)
    r, _, s = _turn(6, '182993.SH 25景川01 2.15 bid 3000', w, sent=True)
    assert s['inquiries'][:2] == [b, a]
    assert r['message_analysis']['target_inquiry_ids'] == [s['inquiries'][2]['inquiry_id']]


@pytest.mark.parametrize('ack, expected', [('我点', 1800), ('要1000万', 1000), ('点1000万', 1000),
                                           ('点1k', 1000), ('我拿900', 900), ('点了', 1800)])
@pytest.mark.parametrize('intervening', ['before', 'after', 'none'])
def test_priced_take_stays_on_its_order_through_transparent_prompts_and_receipts(ack, expected, intervening):
    w, a, b = _several()
    _, w, _ = _turn(5, '32可以点吗？', w)
    if intervening == 'before':
        _, w, _ = _turn(6, '您再看看', w)
    r, w, s = _turn(7, ack, w, sent=True)
    assert s['inquiries'][0] == b
    assert r['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    if intervening == 'after':
        _, w, s = _turn(8, '好的', w)
        assert s['inquiries'][0] == b
    r, _, s = _turn(9, 'done', w)
    assert s['inquiries'][0] == b
    deal, = r['deal_results']
    assert deal['inquiry_id'] == a['inquiry_id']
    assert (deal['fields']['yield_pct'], deal['fields']['volume_wan']) == (2.32, expected)


def test_requested_partial_fill_is_limited_to_the_quoted_size():
    w, a, b = _several()
    _, w, _ = _turn(5, '32可以点吗', w)
    r, w, s = _turn(6, '点2000万', w, sent=True)
    assert any(i['code'] == 'DEAL_VOLUME_CONFLICT' for i in r['issues'])
    assert s['inquiries'] == [b, a] and not r['deal_results']
    r, _, s = _turn(7, 'done', w)
    assert s['inquiries'] == [b, a] and not r['deal_results']


@pytest.mark.parametrize('reply', ['点1000', '我点1000万哈', '点个1000', '可以点1000', '点1000万可以'])
@pytest.mark.parametrize('sent', [True, False])
def test_following_explicit_done_from_either_side_cannot_expand_the_accepted_quantity(reply, sent):
    w, a, b = _several()
    _, w, _ = _turn(5, '32可以点吗', w)
    _, w, _ = _turn(6, '好', w)
    r, w, s = _turn(7, reply, w, sent=True)
    assert r['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    assert s['inquiries'][0] == b
    _, w, _ = _turn(8, '收到', w)
    r, _, s = _turn(9, '成交', w, sent=sent)
    deal, = r['deal_results']
    assert deal['inquiry_id'] == a['inquiry_id'] and deal['fields']['volume_wan'] == 1000
    assert s['inquiries'][0] == b


@pytest.mark.parametrize('reply', ['点1000或1500', '点-1000', '这笔不要了', '不要了', '取消'])
def test_ambiguous_size_and_cancellation_do_not_move_to_a_pending_inquiry(reply):
    w, a, b = _several()
    _, w, _ = _turn(5, '32可以点吗', w)
    r, w, s = _turn(6, reply, w, sent=True)
    assert not r['deal_results'] and s['inquiries'][0] == b
    if reply.startswith('点'):
        assert s['inquiries'][1] == a
        assert any(x.get('code') == 'DEAL_VOLUME_CONFLICT' for x in r['issues'])
    else:
        assert s['inquiries'][1]['status'] == 'cancelled'
    r, _, s = _turn(7, '成交', w)
    assert not r['deal_results'] and s['inquiries'][0] == b


def test_priced_answer_is_still_capped_if_following_done_has_a_larger_explicit_size():
    w, a, b = _several()
    _, w, _ = _turn(5, '32可以点吗', w)
    _, w, _ = _turn(6, '点1000万', w, sent=True)
    r, _, s = _turn(7, '成交1300万', w, sent=True)
    assert s['inquiries'][0] == b and not r['deal_results']
    assert any(x.get('code') == 'DEAL_VOLUME_CONFLICT' for x in r['issues'])


@pytest.mark.parametrize('answer', ['不点', '这只不收', '价格可以', '你先等一下', '我问问', '算了先不买'])
@pytest.mark.parametrize('multiple', [False, True])
def test_rejected_or_partial_answer_then_done_never_confirms_a_trade(answer, multiple):
    if multiple:
        w, _, _ = _several()
    else:
        _, w, _ = _turn(4, 'OFR 182991.SH 25云岭02 2.32 1800')
    _, w, before = _turn(5, '32可以点吗', w)
    r, w, s = _turn(6, answer, w, sent=True)
    assert not r['deal_results'] and s['inquiries'] == before['inquiries']
    r, w, s = _turn(7, 'done', w)
    assert not r['deal_results'] and s['inquiries'] == before['inquiries']
    assert not r['business_rows'] and r['issues']
    fresh, w, s = _turn(8, '182993.SH 25景川01 2.15 bid 3000', w, sent=True)
    actual = fresh['message_analysis']['target_inquiry_ids']
    r, _, s = _turn(9, '成交', w)
    assert r['deal_results'][0]['inquiry_id'] == actual[0]


@pytest.mark.parametrize('text', ['32我收', '32我拿吧', '32我点一下'])
def test_single_price_shorthand_cannot_be_reused_as_a_size_or_require_a_model(text):
    board = '3.40Y 182991.SH 25云岭02 2.34/2.31 --/3200 国利/-- 票面2.49 中债2.33'
    _, wire, _ = _turn(1, board, sent=True, llm_enabled=True)
    r, _, state = _turn(2, text, wire, sent=True, llm_enabled=True)
    q, = state['inquiries']
    assert (q['fields']['our_direction'], q['fields']['yield_pct']) == ('bid', 2.32)
    assert q['fields']['volume_wan'] is None and q['fields']['counter_volume_wan'] is None
    assert not r['message_analysis']['needs_llm_fallback'] and not r['message_analysis']['llm_patch_allowed']
    assert not r['deal_results']


@pytest.mark.parametrize('yesterday', ['', '2.26 1500', '2.31 2300', '2.44 3000'])
def test_first_ticket_credits_only_todays_matching_explicit_mutual_acceptance(yesterday):
    wire = '{}'
    if yesterday:
        _, wire, _ = _turn(1, f'OFR 182991.SH 25云岭02 {yesterday}', wire)
    _, wire, _ = _turn(2, '182991.SH 25云岭02 我要了', wire, sent=True, day=22)
    _, wire, before = _turn(3, '好的', wire, day=22)
    match = before['inquiries'][-1]
    assert not match['fields']['volume_wan'] and not match['fields']['yield_pct']
    ticket = '182991.SH 25云岭02 2.26 1500万 12.22+0 松林证券 卖给 华夏理财合盈73号 约定号 685341'
    result, wire, after = _turn(4, ticket, wire, day=22)
    assert result['deal_results'][0]['inquiry_id'] == match['inquiry_id']
    assert after['inquiries'][:-1] == before['inquiries'][:-1]
    booked = after['inquiries'][-1]['fields']
    assert (booked['volume_wan'], booked['filled_volume_wan'], booked['yield_pct']) == (1500, 1500, 2.26)
    repeat, _, final = _turn(5, ticket, wire, day=22)
    assert not repeat['deal_results'] and final['inquiries'] == after['inquiries']
