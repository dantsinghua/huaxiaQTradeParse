"""资金产品修改的角色、清空与原文保留。只使用合成消息。"""
import json

import pytest

from huaxia.context_amendments import am_account_role_supported
from huaxia.context_workflow import contextual_result, prepare_context
from huaxia.workflow_wire import loads_workflow_object


def turn(n, text, state=None, *, received=False, **extra):
    message = dict(message_id=f'm{n}', source_account_id='a', conversation_id='account-scope',
                   message_time=f'2026-12-19T09:{n:02}:00+08:00', sender_id='b' if received else 'a',
                   message_direction='received' if received else 'sent', raw_text=text, content_type='text',
                   source_text_complete=True, conversation_type='private', deal_condition_rule='oral_required')
    message.update(extra)
    pre = prepare_context(json.dumps(message), json.dumps(state or {}))
    fast = pre['fast'] == 'yes'
    output = pre if fast else contextual_result('{"events":[]}', pre['message_json'], pre['state_json'],
                                                pre['master_data_json'], pre['security_base_state_json'])
    result = loads_workflow_object(output['result_json'], 'result')
    result['state'] = loads_workflow_object(output['state_json'], 'state')
    return result, fast


def pair(state):
    fields = state['inquiries'][0]['fields']
    return fields.get('our_account_raw'), fields.get('counterparty_account_raw')


def opened():
    return turn(1, '华夏合盈31号出7D 5000万 1.75%')[0]['state']


def test_peer_product_never_overwrites_existing_own_and_unmatched_own_preserves_peer():
    previous = opened()
    for i, (text, expected) in enumerate([
        ('本方产品改为华夏合盈32号', ('华夏合盈32号', None)),
        ('对方产品改为星河9号', ('华夏合盈32号', '星河9号')),
        ('本方产品改为青原11号', ('青原11号', '星河9号')),
    ], 2):
        result, fast = turn(i, text, previous)
        assert fast and result['processing_status'] == 'ok'
        assert pair(result['state']) == expected
        assert len(result['changes']) == len(result['business_rows']) == 1
        assert not result['deal_results']
        previous = result['state']


@pytest.mark.parametrize('role,received,slot', [
    ('我方', False, 0), ('本方', False, 0), ('对方', False, 1), ('对手', False, 1),
    ('我方', True, 1), ('本方', True, 1), ('对方', True, 0), ('对手', True, 0),
    ('你方', True, 0), ('我们', True, 1), ('你们', False, 1),
    ('华夏理财', True, 0), ('华理', True, 0),
])
def test_both_speaker_perspectives_override_the_single_populated_account(role, received, slot):
    state = opened()
    msg = dict(message_direction='received' if received else 'sent', raw_text=role + '产品改为星海33号')
    record = next(iter(state['business_quotes'].values()))
    for i, key in enumerate(('our_account_raw','counterparty_account_raw')):
        assert am_account_role_supported(key, '星海33号', msg, record) is (i == slot)
    result, fast = turn(2, msg['raw_text'], state, received=received)
    wanted = list(pair(state))
    wanted[slot] = '星海33号'
    assert fast and pair(result['state']) == tuple(wanted)


@pytest.mark.parametrize('value,local', [('华夏合盈71号', True), ('华夏理财清溪9号', True),
                                         ('华夏银行金海21号', False), ('青云18号', False)])
def test_received_template_uses_explicit_institution_evidence_for_local_label(value, local):
    from huaxia.workflow_candidates import _query_spans

    prior = opened()
    body = '本方产品改为' + value
    incoming = dict(message_direction='received', raw_text=body)
    record = next(iter(prior['business_quotes'].values()))
    for field, expected in (('our_account_raw', local), ('counterparty_account_raw', not local)):
        assert am_account_role_supported(field, value, incoming, record) is expected
    spans = _query_spans(body, 'money_market', incoming)
    assert any(t == 'plan' and value in txt for t, _, txt in spans) is local
    result, fast = turn(2, body, prior, received=True)
    assert fast and pair(result['state']) == ((value, None) if local else ('华夏合盈31号', value))


@pytest.mark.parametrize('received', [False, True])
def test_change_both_products_and_clear_only_the_explicit_side(received):
    first = opened()
    changed, fast = turn(2, '我方产品改为月河77号，对方产品户改为秋水21号', first, received=received)
    subject = 1 if received else 0
    expected = ['月河77号','秋水21号']
    if received:
        expected.reverse()
    assert fast and pair(changed['state']) == tuple(expected)
    assert len(changed['changes']) == 1
    cleared, fast = turn(3, '清空我方产品', changed['state'], received=received)
    expected[subject] = None
    assert fast and pair(cleared['state']) == tuple(expected)
    assert ('counterparty_account_raw' if received else 'our_account_raw') not in cleared['state']['inquiries'][0]['field_sources']
    cleared2, fast = turn(4, '对方产品清空', cleared['state'], received=received)
    assert fast and pair(cleared2['state']) == (None, None)


@pytest.mark.parametrize('body', ['对方产品不要改为海天22号','对方产品改为海天22号吗？',
                                  '如果对方产品改为海天22号','双方产品改为海天22号','产品改一下'])
def test_unclear_or_nonassertive_actor_cannot_change_an_account(body):
    prior = opened()
    result, _ = turn(2, body, prior)
    assert pair(result['state']) == pair(prior)


def test_unambiguous_correction_with_other_terms_unchanged():
    answer, fast = turn(2, '之前写错了，本方产品更正为青原11号，其他不变', opened())
    assert fast and pair(answer['state']) == ('青原11号', None)


def test_clear_must_not_retain_an_earlier_trade_account():
    state = opened()
    done = turn(2, '成交', state, received=True)[0]['state']
    assert len(done['deals']) == 1
    cleared, _ = turn(3, '本方产品清空', done)
    assert pair(cleared['state']) == (None, None)
    assert not cleared['state']['deals'][0]['fields'].get('our_account_raw')


@pytest.mark.parametrize('rule', ['confirmed_or_oral', 'four_elements_and_account'])
def test_clear_required_account_keeps_existing_trade_in_sync_even_if_inquiry_is_draft(rule):
    initial = turn(1, '华夏合盈31号出7D 5000万 1.75%', deal_condition_rule=rule)[0]['state']
    state = turn(2, '对方产品改为枫林31号', initial, deal_condition_rule=rule)[0]['state']
    previous, = state['deals']
    changed, fast = turn(3, '清空本方账户', state, deal_condition_rule=rule)
    assert fast and changed['state']['inquiries'][0]['status'] == 'draft'
    current, = changed['deal_results']
    assert current['deal_id'] == previous['deal_id'] and current['version'] == previous['version'] + 1
    assert not current['fields'].get('our_account_raw')
    assert current['fields']['counterparty_account_raw'] == '枫林31号'
    assert all(not v.get('our_account') for v in changed['business_rows'])
    repeated, _ = turn(4, '清空本方账户', changed['state'], deal_condition_rule=rule)
    assert not repeated['deal_results'] and repeated['state']['deals'] == changed['state']['deals']


@pytest.mark.parametrize('received', [False, True])
def test_correct_only_speaker_product_with_previous_terms_unchanged(received):
    prior = turn(2, '对方产品改为秋阳9号', opened())[0]['state']
    result, fast = turn(3, '更正刚才我方户为金秋23号，其余照旧', prior, received=received)
    other = list(pair(prior))
    other[int(received)] = '金秋23号'
    assert fast and pair(result['state']) == tuple(other)
    assert len(result['changes']) == 1
    assert result['processing_status'] == 'ok' and not result['deal_results']


def test_polite_thanks_alone_cannot_open_an_account_update():
    state = opened()
    result, fast = turn(2, '好呀，多谢啦', state, received=True)
    assert fast and result['processing_status'] == 'ok'
    assert not result['changes'] and not result['issues'] and not result['business_rows']
    assert pair(result['state']) == pair(state)
