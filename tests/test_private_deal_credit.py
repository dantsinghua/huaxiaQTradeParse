"""回执、改量、撤销与旧状态核量的独立合成回归。

成交后明确改量可以超过原询价量。未实核确认单仍须等正式回单，
无明确更正的首次承接、另一笔分单仍须验证可用量和单据身份。
"""
import json
from copy import deepcopy

import pytest

from huaxia import spot_bond_context as bc

C = '2621011.IB'
N = '26农行永续03A'
A = C + ' ' + N

def ask(amount=3600, side='bid'):
    return f'{A} {side} 2.41 {amount}万'

def robot(amount=1600, stage='double', side='bid'):
    suffix = {'double': '二次确认', 'first': '如要素无误请回复', 'robot': ''}[stage]
    return f'债券代码:{C} 债券名称:{N} 金额:{amount} 价格:2.41 交易方向:{side} DONE 交易对手:向阳银行 {suffix}'

def ticket(amount=1600, side='bid', name='向阳银行', code=A, px='2.41'):
    party = name + ' 出给 华夏理财' if side == 'bid' else '华夏理财 出给 ' + name
    return f'{code} {px} {amount}万 明天+0 {party}'

def summary(amount=1600, side='bid'):
    return f'------------单券汇总------------\n{A} 2.41 {side} {amount}万'

def event(s, text, d='received', **kw):
    n = 1 + (s or {}).get('turn_seq', 0)
    m = {'message_id': 'q' + str(n), 'conversation_id': 'isofinal17', 'message_time': f'2026-12-23 10:00:{n:02d}', 'message_direction': d, 'raw_text': text, 'counterparty_name': '向阳银行', 'sender_id': 't1' if d == 'sent' else 't2'}
    m.update(kw)
    return m

def apply(s, m):
    return bc.process_spot_message(m, json.loads(json.dumps(s)) if s else None)

def result(s, text, d='received', **kw):
    return apply(s, event(s, text, d, **kw))

def step(s, text, d='received', **kw):
    return result(s, text, d, **kw)['state']

def start(amount=3600, side='bid'):
    return step(None, ask(amount, side), 'sent')

def ledger(s):
    q = s['inquiries'][0]
    f = q['fields']
    return (f.get('filled_volume_wan'), f.get('remaining_volume_wan'))

def check(state, expected_credit, *, accepted, initial=3600, status=None):
    # 一笔询价按第一次确认的数量结案，之后更正成交只改变这笔成交的要素。
    order = state['inquiries'][0]
    fields = order['fields']
    assert fields['volume_wan'] == accepted and fields['yield_pct'] == 2.41
    assert ledger(state) == (expected_credit, 0)
    assert expected_credit >= 0 and accepted > 0
    assert order['status'] not in ('inquiring', 'negotiating', 'partial_filled')
    if status is not None:
        assert order['status'] == status
    linked = [row for row in state['deals'] if row.get('inquiry_id') == order['inquiry_id']]
    assert len(linked) == 1
    assert linked[0]['proposal_before_confirmation']['volume_wan'] == initial
    assert sum(row.get('credited_volume_wan') or 0 for row in linked
               if row.get('status') not in ('withdrawn', 'cancelled')) == expected_credit
    if expected_credit:
        assert linked[0]['fields']['volume_wan'] == expected_credit

def _assert_independent_ticket(state, amount, index=1):
    current = state['deals'][index]
    assert current['deal_id'] != state['deals'][0]['deal_id']
    assert current.get('inquiry_id') is None
    assert current['fields']['volume_wan'] == amount
    assert not current.get('credited_volume_wan')
    assert not current.get('reserved_volume_wan')

def same(s, u):
    assert len(s['deals']) == len(u['deals']) == 1
    assert s['deals'][0]['deal_id'] == u['deals'][0]['deal_id']
    assert s['deals'][0]['inquiry_id'] == u['deals'][0]['inquiry_id'] == u['inquiries'][0]['inquiry_id']

def strip(s, mode='missing', idx=-1):
    x = deepcopy(s)
    if mode == 'missing':
        x['deals'][idx].pop('credited_volume_wan', None)
    elif mode == 'null':
        x['deals'][idx]['credited_volume_wan'] = None
    return x

@pytest.mark.parametrize('side', ['bid', 'ofr'])
@pytest.mark.parametrize('stage', ['first', 'double', 'robot'])
@pytest.mark.parametrize('amount', [1600, 3600])
def test_robot_formal_then_redelivery(side, stage, amount):
    s = step(start(side=side), robot(amount, stage, side))
    check(s, 0, accepted=amount, status='matched')
    assert s['deals'][0]['credited_volume_wan'] == 0
    if stage == 'first':
        t = step(s, robot(amount, 'double', side))
        check(t, 0, accepted=amount, status='matched')
        same(s, t)
        s = t
    m = event(s, ticket(amount, side))
    u = apply(s, m)['state']
    same(s, u)
    check(u, amount, accepted=amount, status='filled')
    assert u['deals'][0]['confirmation_stage'] == 'broker_ticket'
    for t in [apply(u, m)['state'], step(u, ticket(amount, side))]:
        same(u, t)
        check(t, amount, accepted=amount)
        assert t['deals'][0]['version'] == u['deals'][0]['version']

@pytest.mark.parametrize('mode', ['zero', 'missing', 'null'])
@pytest.mark.parametrize('amount', [1200, 2300])
def test_pending_amend(mode, amount):
    s = strip(step(start(), robot()), mode)
    u = step(s, f'改量为{amount}万')
    same(s, u)
    check(u, 0, accepted=1600, status='matched')
    assert u['deals'][0]['fields']['volume_wan'] == amount
    assert u['deals'][0].get('credited_volume_wan') == s['deals'][0].get('credited_volume_wan')
    assert not u['deals'][0].get('credited_volume_wan')
    assert u['deals'][0]['confirmation_stage'] == s['deals'][0]['confirmation_stage']
    t = step(u, ticket(amount))
    same(u, t)
    check(t, amount, accepted=1600, status='filled')
    check(step(t, ticket(amount)), amount, accepted=1600)

@pytest.mark.parametrize('mode', ['real', 'missing', 'null'])
@pytest.mark.parametrize('origin', ['broker', 'summary', 'oral'])
def test_booked_delta_and_cancel(mode, origin):
    text = {'broker': ticket(), 'summary': summary(), 'oral': '成交1600万'}[origin]
    s = strip(step(start(), text), mode)
    t = step(s, '改量为1800万', reply_to_message_id='q2')
    same(s, t)
    check(t, 1800, accepted=1600)
    v = step(s, '撤销成交', reply_to_message_id='q2')
    check(v, 0, accepted=1600)
    assert v['deals'][0]['status'] == 'withdrawn'
    if origin == 'oral':
        u = step(s, ticket())
        check(u, 1600, accepted=1600)
        same(s, u)
        check(step(u, ticket()), 1600, accepted=1600)

@pytest.mark.parametrize('mode', ['real', 'missing', 'null'])
@pytest.mark.parametrize('action', ['改量为1800万', '撤销成交', ticket(1200)])
def test_zero_summary_does_not_charge_or_refund_others(mode, action):
    s = strip(step(step(start(), ticket()), summary(1200)), mode)
    t = step(s, action, reply_to_message_id='q3')
    check(t, 1600, accepted=1600, status='filled')
    assert t['deals'][0] == s['deals'][0]
    _assert_independent_ticket(t, 1800 if action == '改量为1800万' else 1200)
    assert t['deals'][1]['deal_id'] == s['deals'][1]['deal_id']
    if action == '撤销成交':
        assert t['deals'][1]['status'] == 'withdrawn'

@pytest.mark.parametrize('robot_stage', ['first', 'double', 'robot'])
def test_explicit_oral_already_credited(robot_stage):
    s = step(start(), '成交1600万')
    check(s, 1600, accepted=1600)
    t = step(s, robot(1600, robot_stage))
    same(s, t)
    check(t, 1600, accepted=1600)
    q = step(t, ticket())
    same(t, q)
    check(q, 1600, accepted=1600)
    check(step(q, ticket()), 1600, accepted=1600)

@pytest.mark.parametrize('amend', [False, True])
def test_reserve_not_booked_until_official(amend):
    s = step(start(), '成交')
    check(s, 0, accepted=3600)
    assert s['deals'][0]['reserved_volume_wan'] == 3600
    if amend:
        s = step(s, '改量为1200万')
    target = 1200 if amend else 3600
    check(s, 0, accepted=3600)
    assert s['deals'][0]['reserved_volume_wan'] == target
    u = step(s, ticket(target))
    same(s, u)
    check(u, target, accepted=3600)
    assert not u['deals'][0].get('reserved_volume_wan')
    check(step(u, ticket(target)), target, accepted=3600)

def _assert_same_receipt_batch(state, first, second, *, withdrawn=False):
    # 同条正式单共用首次询价，后续修订和撤销只落在目标分笔。
    assert len(state['inquiries']) == 1
    parent = state['inquiries'][0]
    fields = parent['fields']
    assert fields['volume_wan'] == 1300 + 900
    assert fields['yield_pct'] == 2.41
    assert fields['remaining_volume_wan'] == 0
    assert parent['status'] not in ('inquiring', 'negotiating', 'partial_filled')
    assert len(state['deals']) == 2
    one, two = state['deals']
    assert one['deal_id'] != two['deal_id']
    assert one['inquiry_id'] == two['inquiry_id'] == parent['inquiry_id']
    assert one['source_message_id'] == two['source_message_id']
    assert one['fields']['volume_wan'] == first
    assert two['fields']['volume_wan'] == two['credited_volume_wan'] == second
    assert two['status'] == 'confirmed'
    assert one['status'] == ('withdrawn' if withdrawn else 'confirmed')
    if not withdrawn:
        assert one['credited_volume_wan'] == first
        assert fields['filled_volume_wan'] == 1300 + 900
    assert all(d['fields']['yield_pct'] == 2.41 and not d.get('reserved_volume_wan') for d in (one, two))

def test_two_legs_summary_and_explicit_resize():
    s = step(start(), ticket(1300) + '\n' + ticket(900))
    _assert_same_receipt_batch(s, 1300, 900)
    assert len(s['deals']) == 2
    t = step(s, summary(2200))
    _assert_same_receipt_batch(t, 1300, 900)
    assert t['deals'] == s['deals']
    u = step(s, '第一笔改量为1800万', reply_to_message_id='q2')
    _assert_same_receipt_batch(u, 1800, 900)
    assert u['deals'][1] == s['deals'][1]
    v = step(s, '第一笔改量为2800万', reply_to_message_id='q2')
    _assert_same_receipt_batch(v, 2800, 900)
    assert v['deals'][0]['deal_id'] == s['deals'][0]['deal_id']
    assert v['deals'][0]['credited_volume_wan'] == v['deals'][0]['fields']['volume_wan'] == 2800
    assert v['deals'][1] == s['deals'][1]
    w = step(v, '第一笔撤销成交', reply_to_message_id='q2')
    _assert_same_receipt_batch(w, 2800, 900, withdrawn=True)
    assert w['deals'][1] == s['deals'][1]

def test_first_receipt_does_not_overbook_another_leg():
    s = step(step(start(), robot(1600)), ticket(2300))
    check(s, 0, accepted=1600)
    _assert_independent_ticket(s, 2300)
    r = result(s, ticket(1600))
    assert not r['issues']
    _assert_independent_ticket(r['state'], 2300)
    assert len(r['state']['deals']) == 2
    assert r['state']['deals'][1] == s['deals'][1]
    assert r['state']['deals'][0]['deal_id'] == s['deals'][0]['deal_id']
    assert r['state']['deals'][0]['confirmation_stage'] == 'broker_ticket'
    check(r['state'], 1600, accepted=1600, status='filled')
    repeated = step(r['state'], ticket(1600))
    assert repeated['deals'] == r['state']['deals']
    assert repeated['inquiries'] == r['state']['inquiries']

def test_pending_leg_with_explicit_correction_can_be_confirmed_above_remaining():
    s = step(step(start(), robot(1600)), ticket(2300))
    pending, sibling = s['deals']
    u = step(s, '改量为3500万', reply_to_message_id='q2')
    check(u, 0, accepted=1600, status='matched')
    _assert_independent_ticket(u, 2300)
    assert u['deals'][0]['fields']['volume_wan'] == 3500
    assert u['deals'][0]['credited_volume_wan'] == 0
    assert u['deals'][1] == sibling
    v = step(u, ticket(3500))
    check(v, 3500, accepted=1600, status='filled')
    _assert_independent_ticket(v, 2300)
    assert len(v['deals']) == 2 and v['deals'][0]['deal_id'] == pending['deal_id']
    assert v['deals'][0]['credited_volume_wan'] == 3500
    assert v['deals'][1] == sibling
    repeat = step(v, ticket(3500))
    assert repeat['deals'] == v['deals']
    check(repeat, 3500, accepted=1600, status='filled')
    _assert_independent_ticket(repeat, 2300)
    w = step(repeat, '撤销成交', reply_to_message_id='q2')
    check(w, 0, accepted=1600)
    _assert_independent_ticket(w, 2300)
    assert w['deals'][0]['status'] == 'withdrawn' and w['deals'][1] == sibling

@pytest.mark.parametrize('text', ['3500', '3500万', '量3500万', '2.41 3500万', '我有3500万'])
def test_unrequested_quantity_is_not_a_deal_change(text):
    s = step(start(2000), ticket(1600))
    pristine(s, result(s, text))

@pytest.mark.parametrize('before', [robot(), '成交', '成交1600万', ticket()])
def test_different_size_independent_receipt_cannot_mutate_existing_trade(before):
    s = step(start(2000), before)
    t = step(s, ticket(3500))
    assert t['deals'][0] == s['deals'][0] and t['inquiries'] == s['inquiries']
    assert len(t['deals']) == 2
    independent = t['deals'][1]
    assert independent['deal_id'] != s['deals'][0]['deal_id']
    assert independent['fields']['volume_wan'] == 3500 and not independent.get('inquiry_id')
    assert not independent.get('credited_volume_wan')

@pytest.mark.parametrize('text', ['成交3500万', '先成交3500万'])
def test_initial_acceptance_still_requires_available_size(text):
    s = start(2000)
    r = result(s, text)
    pristine(s, r)
    assert 'DEAL_VOLUME_CONFLICT' in {i['code'] for i in r['issues']}

def test_no_prior_quantity_allows_first_declared_receipt():
    s = step(step(None, A + ' BID 2.41', 'sent'), '成交')
    assert s['deals'][0]['fields'].get('volume_wan') is None
    assert not s['deals'][0].get('credited_volume_wan')
    t = step(s, ticket(3500))
    same(s, t)
    assert t['deals'][0]['credited_volume_wan'] == 3500
    assert ledger(t) == (3500, 0)
    assert t['inquiries'][0]['fields']['volume_wan'] == 3500
    assert not t['deals'][0]['proposal_before_confirmation'].get('volume_wan')
    repeat = step(t, ticket(3500))
    same(t, repeat)
    assert ledger(repeat) == ledger(t) and repeat['deals'] == t['deals']

@pytest.mark.parametrize('booked', [False, True])
def test_cancel_replay_and_refile(booked):
    s = step(start(), robot())
    m = event(s, ticket())
    if booked:
        s = apply(s, m)['state']
    before = deepcopy(s)
    withdraw = event(s, '撤销成交', reply_to_message_id='q3' if booked else 'q2')
    t = apply(s, withdraw)['state']
    check(t, 0, accepted=1600)
    assert t['deals'][0]['status'] == 'withdrawn'
    repeat = apply(t, withdraw)['state']
    assert repeat['deals'] == t['deals']
    check(repeat, 0, accepted=1600)
    if booked:
        repeat = apply(t, m)['state']
        assert repeat['deals'] == t['deals']
        check(repeat, 0, accepted=1600)
    new = step(t, ticket())
    check(new, 0, accepted=1600)
    _assert_independent_ticket(new, 1600)
    assert len(new['deals']) == 2 and new['deals'][-1]['deal_id'] != before['deals'][0]['deal_id']
    check(step(new, ticket()), 0, accepted=1600)
    _assert_independent_ticket(step(new, ticket()), 1600)

def test_old_missing_receipt_after_real_sibling():
    s = step(step(start(), ticket(900)), robot(1600))
    s = strip(s)
    t = step(s, ticket(1600))
    check(t, 900, accepted=900, status='filled')
    _assert_independent_ticket(t, 1600)
    assert t['deals'][0] == s['deals'][0]

def _assert_identified_action(before, after, index, action):
    # 核量历史残缺不会把同会话的精确引用变成另一笔成交。
    target = before['deals'][index]
    updated = after['deals'][index]
    assert [d['deal_id'] for d in before['deals']] == [d['deal_id'] for d in after['deals']]
    assert updated.get('inquiry_id') == target.get('inquiry_id')
    assert updated['version'] == target['version'] + 1
    assert after['quotes'] == before['quotes']
    assert all(d == after['deals'][pos] for pos, d in enumerate(before['deals']) if pos != index)
    for key in ('bond_code', 'market', 'our_direction', 'yield_pct'):
        assert target['fields'].get(key) == updated['fields'].get(key)
    if action == 'withdraw':
        assert updated['status'] == 'withdrawn'
        assert updated['fields']['volume_wan'] == target['fields']['volume_wan']
    elif action == 'amend':
        assert updated['fields']['volume_wan'] == 1800
        assert updated['confirmation_stage'] == target['confirmation_stage']
        assert updated['status'] == target['status']
        assert not updated.get('credited_volume_wan')
    else:
        assert action == 'ticket'
        assert updated['confirmation_stage'] == 'broker_ticket'
        assert updated['fields']['volume_wan'] == 1600
        assert updated['status'] == 'confirmed'
    if target.get('inquiry_id'):
        assert before['inquiries'][0]['inquiry_id'] == after['inquiries'][0]['inquiry_id'] == target['inquiry_id']
        assert after['inquiries'][0]['fields']['volume_wan'] == 1600
        assert after['inquiries'][0]['status'] not in ('inquiring', 'negotiating', 'partial_filled')
        assert ledger(after) == (1600 if action == 'ticket' else 0, 0)
    else:
        assert after.get('inquiries') == before.get('inquiries')
        assert not updated.get('credited_volume_wan')
        assert not updated.get('reserved_volume_wan')


@pytest.mark.parametrize('body', ['撤销成交', '改量为1800万', ticket(1600)])
def test_legacy_unknown_balance_stops(body):
    s = strip(step(start(), robot()))
    f = s['inquiries'][0]['fields']
    f.update(filled_volume_wan=500, remaining_volume_wan=3100)
    t = step(s, body, reply_to_message_id='q2')
    operation = 'withdraw' if body == '撤销成交' else 'amend' if body == '改量为1800万' else 'ticket'
    _assert_identified_action(s, t, 0, operation)
    # 无效报价号不能被消息引用静默覆盖。
    rejected = result(s, body, reply_to_message_id='q2', target_quote_id='unknown-quote')
    pristine(s, rejected)
    assert rejected['issues']

@pytest.mark.parametrize('body', ['撤销成交', '改量为1800万', ticket(1600)])
def test_multiple_unmarked_stops(body):
    s = strip(strip(step(step(start(), ticket(900)), robot(1600)), idx=0))
    t = step(s, body, reply_to_message_id='q3')
    operation = 'withdraw' if body == '撤销成交' else 'amend' if body == '改量为1800万' else 'ticket'
    _assert_identified_action(s, t, 1, operation)
    # 无效报价号不能被消息引用静默覆盖。
    rejected = result(s, body, reply_to_message_id='q3', target_quote_id='unknown-quote')
    pristine(s, rejected)
    assert rejected['issues']

@pytest.mark.parametrize('body', ['撤销成交', '改量为1800万', ticket(1600)])
def test_different_day_does_not_reconstruct_from_hot_set(body):
    s = strip(step(start(), robot()))
    t = step(s, body, message_time='2026-12-24 10:00:03', reply_to_message_id='q2')
    operation = 'withdraw' if body == '撤销成交' else 'amend' if body == '改量为1800万' else 'ticket'
    _assert_identified_action(s, t, 0, operation)
    # 无效报价号不能被消息引用静默覆盖。
    rejected = result(s, body, message_time='2026-12-24 10:00:03', reply_to_message_id='q2', target_quote_id='unknown-quote')
    pristine(s, rejected)
    assert rejected['issues']
    assert t['inquiries'][0]['status'] == 'expired'

@pytest.mark.parametrize('body', [ticket(1600), '撤销成交'])
def test_recorded_credits_still_work_across_days(body):
    s = step(start(), robot())
    if body == '撤销成交':
        s = step(s, ticket())
    t = step(s, body, message_time='2026-12-24 10:00:03', reply_to_message_id='q2')
    check(t, 0 if body == '撤销成交' else 1600, accepted=1600, status='expired')

def test_compaction_zero_survives():
    s = step(step(start(), ticket()), summary(1200))
    for d in s['deals']:
        assert bc._compact_deal_summary(d)['credited_volume_wan'] == d['credited_volume_wan']

def test_legacy_no_field_non_cash_action_does_not_hydrate():
    s = strip(step(start(), robot()))
    t = step(s, '稍后再说')
    assert t['deals'] == s['deals'] and ledger(t) == ledger(s)

def pristine(before, result):
    assert before['deals'] == result['state']['deals']
    assert before['inquiries'] == result['state']['inquiries']
    assert before['quotes'] == result['state']['quotes']
    assert not result['deal_results'] and (not result['amendment_results'])
    assert 'DEAL_AMEND' not in result['message_analysis']['intents']

@pytest.mark.parametrize('text', [
    '改量为-4800万', '本方产品改为华夏合盈61号，量改为0万',
    '量改为-4800万，清算改为今天+0', '清算改为今天+0，量改为-5万',
    '量改为4800万，价格改为2.49', '成交量改为0万', '改量为0.5万',
    '如果改量为1800万', '改量为1800万可以吗？',
])
def test_reject_one_no_legacy_write(text):
    s = strip(step(start(), robot()))
    pristine(s, result(s, text))

@pytest.mark.parametrize('origin', [robot(), ticket(), '成交1600万', '成交'])
@pytest.mark.parametrize('other', [
    '清算改为13.46+0', '清算改为明天+X', '清算改为无效日', '清算改为',
    '价格改为2.49', '交易方向改为ofr', '券码改为2621091.IB',
    '本方产品改为123', '本方产品改为待定', '对方产品改为华夏合盈61号',
    '对手机构改为花园银行',
])
@pytest.mark.parametrize('other_first', [False, True])
def test_invalid_field_blocks_entire_quantity_amendment(origin, other, other_first):
    s = step(start(2000), origin, counterparty_institution='向阳银行')
    terms = [other, '量改为3500万'] if other_first else ['量改为3500万', other]
    pristine(s, result(s, '，'.join(terms)))

@pytest.mark.parametrize('origin', ['成交1600万', '成交'])
@pytest.mark.parametrize('invalid', ['量改为-5万', '价格改为2.49'])
@pytest.mark.parametrize('invalid_first', [False, True])
def test_institution_completion_cannot_consume_invalid_field(origin, invalid, invalid_first):
    s = step(start(2000), origin)
    assert s['deals'][0]['fields']['counterparty_from_session']
    institution = '对手机构改为花园银行'
    terms = [invalid, institution] if invalid_first else [institution, invalid]
    pristine(s, result(s, '，'.join(terms)))

@pytest.mark.parametrize('origin', ['成交1600万', '成交'])
def test_first_explicit_institution_still_allowed_without_conflicting_column(origin):
    s = step(start(2000), origin)
    t = step(s, '对手机构改为花园银行')
    same(s, t)
    f = t['deals'][0]['fields']
    assert f['counterparty_name'] == '花园银行' and not f['counterparty_from_session']
    assert f['volume_wan'] == s['deals'][0]['fields']['volume_wan']
    assert ledger(t) == ledger(s)

@pytest.mark.parametrize('side', ['bid', 'ofr'])
def test_unambiguous_bare_resize_exceeds_original_without_reference(side):
    s = step(start(2000, side), ticket(1600, side))
    u = step(s, '改3500')
    same(s, u)
    assert u['deals'][0]['fields']['volume_wan'] == 3500
    assert u['deals'][0]['credited_volume_wan'] == 3500
    assert u['deals'][0]['fields']['our_direction'] == side
    check(u, 3500, accepted=1600, initial=2000, status='filled')
    confirm = step(u, ticket(3500, side))
    same(u, confirm)
    check(confirm, 3500, accepted=1600, initial=2000, status='filled')
    assert confirm['deals'][0]['version'] == u['deals'][0]['version']
    cancel = step(confirm, '撤销成交', reply_to_message_id='q2')
    check(cancel, 0, accepted=1600, initial=2000)
    assert cancel['deals'][0]['status'] == 'withdrawn'

@pytest.mark.parametrize('text', [
    '第一笔改量为1600万，第二笔改量为0万', '第一笔改量为1900万，第二笔改量为-2000万',
    '全部改量为-2000万', '这两笔都改量为0万', '第一笔改量为1600万，第三笔改量为1000万',
    '第一笔改量为1600万，第二笔改量为0.5万', '第一笔改量为1600万，第二笔改量为未知',
])
def test_reject_group_no_legacy_write(text):
    s = strip(step(start(), ticket(1300) + '\n' + ticket(900)), idx=0)
    pristine(s, result(s, text, reply_to_message_id='q2'))

@pytest.mark.parametrize('text', ['改量为1600万', '撤销成交'])
def test_reject_wrong_reference_no_legacy_write(text):
    s = strip(step(start(), ticket(1300) + '\n' + ticket(900)), idx=0)
    pristine(s, result(s, text, reply_to_message_id='q2', target_quote_id='unrelated'))

def test_valid_group_commits_only_after_validation():
    s = strip(step(start(), ticket(1300) + '\n' + ticket(900)), idx=0)
    r = result(s, '第一笔改量为1600万，第二笔改量为1000万', reply_to_message_id='q2')
    assert len(r['deal_results']) == 2 and len(r['amendment_results']) == 2
    _assert_same_receipt_batch(r['state'], 1600, 1000)
    assert [d['fields']['volume_wan'] for d in r['state']['deals']] == [1600, 1000]
    assert [d['credited_volume_wan'] for d in r['state']['deals']] == [1600, 1000]

@pytest.mark.parametrize('text, amounts', [
    ('第一笔改量为1600万，第二笔改量为3200万', [1600, 3200]),
    ('第一笔改量为1900万，第二笔改量为2000万', [1900, 2000]),
    ('全部改量为2000万', [2000, 2000]),
    ('这两笔都改量为2000万', [2000, 2000]),
])
def test_explicit_group_resize_credits_each_leg_and_withdraws_one(text, amounts):
    s = strip(step(start(), ticket(1300) + '\n' + ticket(900)), idx=0)
    r = result(s, text, reply_to_message_id='q2')
    t = r['state']
    assert not r['issues'] and len(r['deal_results']) == len(r['amendment_results']) == 2
    assert [d['deal_id'] for d in t['deals']] == [d['deal_id'] for d in s['deals']]
    assert [d['fields']['volume_wan'] for d in t['deals']] == amounts
    assert [d['credited_volume_wan'] for d in t['deals']] == amounts
    assert t['deals'][0]['inquiry_id'] == s['inquiries'][0]['inquiry_id']
    _assert_same_receipt_batch(t, amounts[0], amounts[1])
    u = step(t, '第一笔撤销成交', reply_to_message_id='q2')
    _assert_same_receipt_batch(u, amounts[0], amounts[1], withdrawn=True)
    assert u['deals'][1] == t['deals'][1]

@pytest.mark.parametrize('side', ['bid', 'ofr'])
@pytest.mark.parametrize('path', [(1200, 3500, 4100, 900), (3500, 4800, 4000, 1400)])
@pytest.mark.parametrize('origin', ['broker', 'oral', 'summary', 'robot', 'reserved'])
def test_repeated_deal_resize_books_net_delta_only(side, path, origin):
    before = {
        'broker': ticket(1600, side), 'oral': '成交1600万', 'summary': summary(1600, side),
        'robot': robot(1600, side=side), 'reserved': '成交',
    }[origin]
    s = step(start(2000, side), before)
    immediate = origin in ('broker', 'oral', 'summary')
    for amount in path:
        action = '改3500' if amount == 3500 else f'改量为{amount}万'
        m = event(s, action, reply_to_message_id='q2')
        r = apply(s, m)
        u = r['state']
        same(s, u)
        assert 'DEAL_AMEND' in r['message_analysis']['intents'] and not r['issues']
        d = u['deals'][0]
        assert d['version'] == s['deals'][0]['version'] + 1
        assert d['fields']['volume_wan'] == amount and d['fields']['our_direction'] == side
        assert d['fields']['yield_pct'] == 2.41
        assert (d.get('credited_volume_wan') or 0) == (amount if immediate else 0)
        if origin == 'reserved':
            assert d['reserved_volume_wan'] == amount
        check(u, amount if immediate else 0, accepted=(2000 if origin == 'reserved' else 1600), initial=2000)
        duplicate = apply(u, m)['state']
        assert duplicate['deals'] == u['deals'] and duplicate['inquiries'] == u['inquiries']
        s = u
    receipt = step(s, ticket(path[-1], side))
    same(s, receipt)
    check(receipt, path[-1], accepted=(2000 if origin == 'reserved' else 1600), initial=2000, status='filled')
    repeat = step(receipt, ticket(path[-1], side))
    assert repeat['deals'] == receipt['deals']
    check(repeat, path[-1], accepted=(2000 if origin == 'reserved' else 1600), initial=2000)
    cancelled = step(repeat, '撤销成交', reply_to_message_id='q2')
    assert cancelled['deals'][0]['status'] == 'withdrawn'
    check(cancelled, 0, accepted=(2000 if origin == 'reserved' else 1600), initial=2000)

@pytest.mark.parametrize('mode', ['real', 'missing', 'null'])
def test_existing_leg_can_move_above_original_and_back(mode):
    s = step(start(), ticket(1300) + '\n' + ticket(900))
    first, other = s['deals']
    for size in (800, 3500, 5200, 3000, 1900, 4200):
        r = result(strip(s, mode, idx=0), f'第一笔改量为{size}万', reply_to_message_id='q2')
        assert not r['issues'] and len(r['deal_results']) == 1
        u = r['state']
        assert len(u['deals']) == 2 and u['deals'][1] == other
        assert u['deals'][0]['deal_id'] == first['deal_id']
        assert u['deals'][0]['fields']['volume_wan'] == u['deals'][0]['credited_volume_wan'] == size
        _assert_same_receipt_batch(u, size, 900)
        s = u
    t = step(strip(s, mode, idx=0), '第一笔撤销成交', reply_to_message_id='q2')
    assert t['deals'][0]['status'] == 'withdrawn' and t['deals'][1] == other
    _assert_same_receipt_batch(t, size, 900, withdrawn=True)

def test_resize_requires_authorized_role_and_reference():
    s = step(start(2000), ticket(1600))
    pristine(s, result(s, '对方产品改为华夏合盈61号，量改为3500万'))
    pristine(s, result(s, '改量为3500万', reply_to_message_id='q2', target_quote_id='foreign'))
    r = result(s, '改量为3500万', message_time='2026-12-24 10:00:03')
    assert r['state']['deals'] == s['deals'] and ledger(r['state']) == ledger(s)
    assert not r['deal_results'] and not r['amendment_results']
    # 已正式结案的询价不能靠次日无引用指令重开。在谈询价另行核对过期。
    assert s['inquiries'][0]['status'] == 'filled'
    assert r['state']['inquiries'] == s['inquiries']
    assert r['state']['quotes'] == s['quotes']
    open_state = start(2000)
    assert open_state['inquiries'][0]['status'] == 'inquiring'
    next_day = result(open_state, '改量为3500万', message_time='2026-12-24 10:00:03')
    assert next_day['state']['inquiries'][0]['status'] == 'expired'
    assert not next_day['deal_results'] and not next_day['amendment_results']
    assert next_day['state']['inquiries'][0]['fields'] == open_state['inquiries'][0]['fields']

@pytest.mark.parametrize('field', ['missing-day', 'missing-parent', 'conflicting-left', 'missing-filled', 'cross-sibling', 'archived-parent'])
def test_incomplete_prior_proof_stops(field):
    s = strip(step(step(start(), ticket(900)), robot(1600)))
    d = s['deals'][1]
    q = s['inquiries'][0]
    f = q['fields']
    if field == 'missing-day':
        d.pop('trade_day', None)
        s['sources'][d['source_message_id']].pop('message_time', None)
    if field == 'missing-parent':
        s['sources'][q['created_message_id']].pop('message_time', None)
    if field == 'conflicting-left':
        f['remaining_volume_wan'] += 1
    if field == 'missing-filled':
        f.pop('filled_volume_wan')
    if field == 'cross-sibling':
        s['deals'][0]['trade_day'] = '2026-12-22'
    if field == 'archived-parent':
        s['booked_inquiries'] = {q['inquiry_id']: q}
        s['inquiries'] = []
    r = result(s, ticket(1600), reply_to_message_id='q3')
    _assert_identified_action(s, r['state'], 1, 'ticket')
    assert not r['issues'] and len(r['deal_results']) == 1
    assert r['deal_results'][0]['deal_id'] == s['deals'][1]['deal_id']
    rejected = result(s, ticket(1600), reply_to_message_id='q3', target_quote_id='unknown-quote')
    pristine(s, rejected)
    assert rejected['issues']

@pytest.mark.parametrize('action', ['改量为1800万', '撤销成交'])
def test_ledger_only_zero_never_allocated(action):
    s = step(step(start(), ticket()), summary(1200))
    assert s['deals'][1]['credited_volume_wan'] == 0
    t = step(s, action, reply_to_message_id='q3')
    assert t['deals'][1]['credited_volume_wan'] == 0 and t['deals'][0] == s['deals'][0]
    check(t, 1600, accepted=1600)

def test_reference_only_unreported_own_size_keeps_legacy_treatment():
    a = step(None, ask(3600, 'ofr'), 'received')
    s = step(a, ticket(3600))
    q = s['inquiries'][0]
    assert q['fields']['volume_wan'] == q['fields']['counter_volume_wan'] == 3600
    assert not s['deals'][0]['proposal_before_confirmation'].get('volume_wan')
    t = step(s, '改量为4200万')
    same(s, t)
    assert t['inquiries'][0]['fields']['volume_wan'] == 3600
    assert t['inquiries'][0]['fields']['remaining_volume_wan'] == 0
    assert t['deals'][0]['fields']['volume_wan'] == 4200

def test_no_parent_remains_independent():
    s = step(None, ticket())
    assert not s['inquiries'] and (not s['deals'][0].get('inquiry_id'))
    t = step(s, '改量为4600万')
    assert t['deals'][0]['fields']['volume_wan'] == 4600 and (not t['inquiries'])

@pytest.mark.parametrize('before, booked', [
    (robot(3600), False), (ticket(3600), True), ('成交3600万', True),
    ('成交', False), (summary(3600), True),
])
@pytest.mark.parametrize('change, extra', [
    ('改量为4200万', {}),
    ('本方产品改为华夏合盈61号，量改为4200万', {'our_account_raw': '华夏合盈61号'}),
    ('量改为4200万，本方产品改为华夏合盈61号', {'our_account_raw': '华夏合盈61号'}),
    ('量改为4200万，清算改为今天+0', {'settlement_raw': '今天+0'}),
    ('清算改为今天+0，量改为4200万', {'settlement_raw': '今天+0'}),
])
def test_confirmed_resize_preserves_original_terms_and_other_fields(before, booked, change, extra):
    s = step(start(), before)
    r = result(s, change)
    u = r['state']
    same(s, u)
    assert not r['issues'] and 'DEAL_AMEND' in r['message_analysis']['intents']
    old, new = s['deals'][0], u['deals'][0]
    assert new['version'] == old['version'] + 1
    assert new['fields']['volume_wan'] == 4200
    for key in ('bond_code', 'bond_name', 'market', 'our_direction', 'yield_pct', 'counterparty_name'):
        assert new['fields'].get(key) == old['fields'].get(key)
    for key in ('settlement_raw', 'our_account_raw', 'counterparty_account_raw'):
        assert new['fields'].get(key) == extra.get(key, old['fields'].get(key))
    check(u, 4200 if booked else 0, accepted=3600)
    assert (new.get('credited_volume_wan') or 0) == (4200 if booked else 0)
    if before == '成交':
        assert new['reserved_volume_wan'] == 4200

@pytest.mark.parametrize('before', [robot(3600), ticket(3600), '成交3600万', '成交', summary(3600)])
def test_explicit_resize_then_same_size_receipt_is_credited_exactly_once(before):
    s = step(start(), before)
    q = step(s, '改量为4200万')
    same(s, q)
    assert q['deals'][0]['fields']['volume_wan'] == 4200
    check(q, 0 if before in (robot(3600), '成交') else 4200, accepted=3600)
    m = event(q, ticket(4200))
    t = apply(q, m)['state']
    same(s, t)
    check(t, 4200, accepted=3600, status='filled')
    assert t['deals'][0]['credited_volume_wan'] == 4200
    assert not t['deals'][0].get('reserved_volume_wan')
    for duplicate in (apply(t, m)['state'], step(t, ticket(4200))):
        same(t, duplicate)
        check(duplicate, 4200, accepted=3600, status='filled')
        assert duplicate['deals'][0]['version'] == t['deals'][0]['version']

@pytest.mark.parametrize('before', [robot(3600), ticket(3600), '成交3600万', '成交', summary(3600)])
def test_lower_full_quantity_is_allowed(before):
    s = step(start(), before)
    t = step(s, '改量为2500万')
    same(s, t)
    assert t['deals'][0]['fields']['volume_wan'] == 2500
    check(t, 2500 if ledger(s)[0] else 0, accepted=3600)
B = '2621021.IB 26工行永续06B'

@pytest.mark.parametrize('body', ['撤单', A + ' 撤单', '这笔撤了', '不要了', A + ' 不要了'])
@pytest.mark.parametrize('done', ['成交1600万', '成交3600万'])
def test_unknown_legacy_cancel_is_atomic(body, done):
    s = strip(step(start(), done))
    s['inquiries'][0]['fields'].update(filled_volume_wan=500, remaining_volume_wan=3100)
    r = result(s, body, 'sent')
    updated = r['state']
    assert len(updated['deals']) == len(updated['inquiries']) == 1
    assert updated['deals'][0]['deal_id'] == s['deals'][0]['deal_id']
    assert updated['deals'][0]['status'] == 'withdrawn'
    assert updated['deals'][0]['fields'] == s['deals'][0]['fields']
    assert updated['inquiries'][0]['status'] == 'cancelled'
    assert ledger(updated) == (0, 0)
    assert r['message_analysis']['target_inquiry_ids'] == [s['inquiries'][0]['inquiry_id']]
    replay = result(s, body, 'sent', target_quote_id='unknown-quote')
    pristine(s, replay)
    assert replay['issues']

@pytest.mark.parametrize('done', ['成交1600万', '成交3600万', '成交'])
@pytest.mark.parametrize('mode', ['real', 'missing'])
@pytest.mark.parametrize('body', ['撤单', A + ' 撤单'])
def test_known_child_cancel_refunds_once(body, done, mode):
    s = strip(step(start(), done), mode)
    m = event(s, body, 'sent')
    r = apply(s, m)
    u = r['state']
    check(u, 0, accepted=(1600 if done == '成交1600万' else 3600), status='cancelled')
    assert len(r['deal_results']) == 1 and r['deal_results'][0]['status'] == 'withdrawn'
    assert u['deals'][0]['status'] == 'withdrawn'
    assert u['inquiries'][0]['version'] == s['inquiries'][0]['version'] + 1
    assert u['deals'][0]['version'] == s['deals'][0]['version'] + 1
    assert r['message_analysis']['target_inquiry_ids'] == [s['inquiries'][0]['inquiry_id']]
    replay = apply(u, m)
    assert replay['state']['deals'] == u['deals'] and replay['state']['inquiries'] == u['inquiries']

def make_group():
    s = step(start(), '成交1600万')
    s = step(s, B + ' bid 2.51 3300万', 'sent')
    s = step(s, '成交1100万')
    assert len(s['inquiries']) == len(s['deals']) == 2
    assert all((d['status'] == 'matched' for d in s['deals']))
    return s

def test_group_precheck_unknown_second():
    s = strip(make_group())
    s['inquiries'][1]['fields'].update(filled_volume_wan=500, remaining_volume_wan=2800)
    before = deepcopy(s)
    items = []
    assert bc._withdraw_matched_before_cancel(s, s['inquiries'], 'z', items)
    assert len(items) == 2
    assert {d['deal_id'] for d in items} == {d['deal_id'] for d in before['deals']}
    assert all(d['status'] == 'withdrawn' for d in items)
    assert all(o['fields']['remaining_volume_wan'] == o['fields']['filled_volume_wan'] == 0 for o in s['inquiries'])
    assert all(o['status'] not in ('inquiring', 'negotiating', 'partial_filled') for o in s['inquiries'])
    assert [d['fields'] for d in s['deals']] == [d['fields'] for d in before['deals']]

def test_group_helper_partial_selection():
    s = strip(make_group())
    s['inquiries'][1]['fields'].update(filled_volume_wan=500, remaining_volume_wan=2800)
    old = deepcopy(s)
    items = []
    assert bc._withdraw_matched_before_cancel(s, s['inquiries'][:1], 'z', items)
    assert len(items) == 1 and items[0]['status'] == 'withdrawn'
    assert s['inquiries'][1] == old['inquiries'][1] and s['deals'][1] == old['deals'][1]
    assert ledger(s) == (0, 0)
    assert s['inquiries'][0]['status'] not in ('inquiring', 'negotiating', 'partial_filled')

def test_group_helper_known_both():
    s = make_group()
    items = []
    assert bc._withdraw_matched_before_cancel(s, s['inquiries'], 'z', items)
    assert len(items) == 2 and all((d['status'] == 'withdrawn' for d in items))
    assert all(i['fields']['filled_volume_wan'] == i['fields']['remaining_volume_wan'] == 0
               for i in s['inquiries'])
    assert all(i['status'] not in ('inquiring', 'negotiating', 'partial_filled') for i in s['inquiries'])

def test_group_with_known_and_unresolved_no_changes():
    s = strip(make_group())
    s['inquiries'][1]['fields'].update(filled_volume_wan=500, remaining_volume_wan=2800)
    r = result(s, '两笔全部撤单', 'sent')
    pristine(s, r)
    assert not r['message_analysis']['target_inquiry_ids']

def test_group_no_deals_existing_cancel_still_valid():
    s = step(None, ask() + '\n' + B + ' bid 2.51 3300万', 'sent')
    assert len(s['inquiries']) == 2
    r = result(s, '两笔全部撤单', 'sent', reply_to_message_id='q1')
    assert all((i['status'] == 'cancelled' for i in r['state']['inquiries']))
    assert not r['deal_results']

def test_masked_target_untouched_sibling():
    s = strip(make_group())
    s['inquiries'][1]['fields'].update(filled_volume_wan=500, remaining_volume_wan=2800)
    r = result(s, B + ' 撤单', 'sent')
    updated = r['state']
    assert len(r['deal_results']) == 1
    assert r['message_analysis']['target_inquiry_ids'] == [s['inquiries'][1]['inquiry_id']]
    assert updated['inquiries'][0] == s['inquiries'][0] and updated['deals'][0] == s['deals'][0]
    assert updated['deals'][1]['deal_id'] == s['deals'][1]['deal_id']
    assert updated['deals'][1]['status'] == 'withdrawn'
    assert updated['inquiries'][1]['status'] == 'cancelled'
    assert updated['inquiries'][1]['fields']['remaining_volume_wan'] == updated['inquiries'][1]['fields']['filled_volume_wan'] == 0
    misdirected = result(s, B + ' 撤单', 'sent', target_quote_id='unknown-quote')
    pristine(s, misdirected)
    assert misdirected['issues']

def test_twice_direct_same_deal_no_extra_credit():
    s = step(start(), ticket(1300) + '\n' + ticket(900))
    bc._withdraw_deal(s, s['deals'][0], 'custom', [])
    before = deepcopy(s)
    bc._withdraw_deal(s, s['deals'][0], 'duplicate', [])
    assert s == before
    _assert_same_receipt_batch(s, 1300, 900, withdrawn=True)
