"""合成询价，两个价格尾数隔着谈价用语时不得新增债券。"""
import json

import pytest

from huaxia.spot_bond_context import _extract_new_bond_from_line
from huaxia.spot_bond_parser import _bond_name_matches
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


def _send(text, turn=1, wire='{}', side='sent'):
    m = {'message_id': f'pc{turn}', 'message_time': f'2026-12-21T10:04:{turn:02d}+08:00',
         'sender_id': 'local' if side == 'sent' else 'external', 'message_direction': side,
         'conversation_id': 'price-choice', 'conversation_type': 'single', 'raw_text': text}
    out = prepare_spot_context(json.dumps(m), wire)
    return loads_workflow_object(out['result_json'], 'result'), out['state_json']


@pytest.mark.parametrize('line', ['问问24或23还有吗', '24不行就23', '问问24还是23', '23能不能到22', '23或者22可以么',
                                  '24以上25以下看看', '问下24到25有没有', '帮问 24 或者 23 可以吗'])
def test_alternative_price_query_cannot_create_an_issuer_or_pick_a_price(line):
    _, state = _send('25云岭02 2.255 bid 2000')
    _, state = _send('25风泽01 2.24 bid 3500', 2, state)
    prior = loads_workflow_object(state, 'state')
    result, after = _send(line, 3, state)
    current = loads_workflow_object(after, 'state')
    assert not list(_bond_name_matches(line))
    assert _extract_new_bond_from_line(line)[2] is None
    assert current['inquiries'] == prior['inquiries']
    assert set(current['bond_anchors']) == set(prior['bond_anchors'])
    assert current['focus_inquiry_id'] == prior['focus_inquiry_id']
    assert all(not result[k] for k in ('deal_results', 'quote_results', 'changes', 'amendment_results'))
    assert not result['message_analysis']['llm_patch_allowed']


@pytest.mark.parametrize('bond', ['24南京银行01', '25长城滨银汽车债01', 'GC和闽K1', '横琴17A1', '25鲁虹桥MTN001(科创)'])
def test_actual_bond_with_a_series_number_retains_both_digits(bond):
    result, _ = _send(f'{bond} 2.235 bid 2300')
    fields = result['current_results'][0]['fields']
    assert fields['bond_name'] == bond
    assert fields['our_direction'] == 'bid'
    assert fields['yield_pct'] == 2.235
    assert fields['volume_wan'] == 2300


_FORWARD = ('91D  258067.SH  25云岭02  2.36/2.31  --/2800  --/国利  主/债-/AAA  '
            '昨日中债2.35/2.32  14:25:00')


def _unpriced_then_forward(body=_FORWARD):
    start, state = _send('25云岭02 3000万')
    reference, state = _send(body, 2, state)
    # 2026-12-23 口径：本方转发制式盘口标记 reference_only 只读资料（无 quote_id、不入 state.quotes、不发 Quebee）。
    assert reference['quote_results']
    assert all(q.get('reference_only') is True and q.get('status') == 'reference'
               and q.get('quote_id') is None and q.get('message_direction') == 'sent'
               for q in reference['quote_results'])
    assert not reference['deal_results']
    decoded = loads_workflow_object(state, 'state')
    assert not decoded['quotes']
    original, = decoded['inquiries']
    assert original['inquiry_id'] == start['current_results'][0]['inquiry_id']
    assert original['fields'].get('yield_pct') is None
    return original, state


def test_take_size_after_forward_on_an_open_unpriced_order_uses_only_the_selected_offer():
    original, state = _unpriced_then_forward()
    result, wire = _send('点1600了', 3, state)
    live, = loads_workflow_object(wire, 'state')['inquiries']
    assert live['inquiry_id'] == original['inquiry_id']
    fields = live['fields']
    assert (fields['our_direction'], fields['yield_pct'], fields['volume_wan']) == ('bid', 2.31, 1600)
    assert fields['our_direction_source'] == 'action'
    assert not any(fields.get(k) for k in ('counter_yield_pct', 'counter_volume_wan', 'counter_market_quote_id'))
    assert not result['deal_results'] and not result['quote_results']
    assert live['status'] not in ('filled', 'matched')


@pytest.mark.parametrize('instruction', ['1600万', '点3000', '点1600吗', '不点1600', '如果还能出就点1600'])
def test_forward_is_not_a_price_for_oversize_or_unconfirmed_quantity(instruction):
    _, state = _unpriced_then_forward()
    result, wire = _send(instruction, 3, state)
    assert not result['deal_results']
    assert all(i['fields'].get('yield_pct') is None for i in loads_workflow_object(wire, 'state')['inquiries'])


def test_forward_of_same_bond_with_two_different_prices_is_ambiguous():
    _, state = _unpriced_then_forward(_FORWARD + '\n' + _FORWARD.replace('2.31', '2.30'))
    result, wire = _send('点1600', 3, state)
    assert not result['deal_results']
    assert all(i['fields'].get('yield_pct') is None for i in loads_workflow_object(wire, 'state')['inquiries'])


@pytest.mark.parametrize('first,second', [('bid', 'ofr'), ('ofr', 'bid')])
@pytest.mark.parametrize('reply', ['好的', '点'])
def test_named_opposite_order_has_its_own_id_and_does_not_reuse_prior_size(first, second, reply):
    _, state = _send(f'182991.SH 25云岭02 2.235 {first} 2500')
    _, state = _send(reply, 2, state, 'received')
    old, = loads_workflow_object(state, 'state')['inquiries']
    result, wire = _send(f'182991.SH 25云岭02 {second} 2.225', 3, state)
    prior, new = loads_workflow_object(wire, 'state')['inquiries']
    assert prior == old and new['inquiry_id'] != prior['inquiry_id']
    assert result['message_analysis']['target_inquiry_ids'] == [new['inquiry_id']]
    assert new['status'] == 'inquiring'
    assert not result['deal_results']
    assert (new['fields']['our_direction'], new['fields']['yield_pct']) == (second, 2.225)
    for field in ('volume_wan', 'counter_yield_pct', 'counter_volume_wan', 'counter_market_quote_id'):
        assert new['fields'].get(field) is None
    _, wire = _send(f'182991.SH 25云岭02 {second} 2.215', 4, wire)
    still, updated = loads_workflow_object(wire, 'state')['inquiries']
    assert still == old and updated['inquiry_id'] == new['inquiry_id']
    assert updated['fields']['yield_pct'] == 2.215 and not updated['fields'].get('volume_wan')


def test_same_side_update_and_first_explicit_direction_still_use_existing_id():
    for start in ['25云岭02 2.235 ofr 2500', '25云岭02 2500万']:
        _, state = _send(start)
        inquiry, = loads_workflow_object(state, 'state')['inquiries']
        result, wire = _send('25云岭02 2.215 ofr', 2, state)
        current, = loads_workflow_object(wire, 'state')['inquiries']
        assert result['message_analysis']['target_inquiry_ids'] == [inquiry['inquiry_id']]
        assert current['fields']['our_direction'] == 'ofr' and current['fields']['volume_wan'] == 2500


def test_price_alternatives_do_not_consume_other_bond_names_or_multiple_amounts():
    from huaxia.spot_bond_context import _is_question_clause

    names = ['25云岭02', '25风泽01']
    text = '或者'.join(names) + ' 收2000'
    assert [match[0] for match in _bond_name_matches(text)] == names
    assert not _is_question_clause(text, True)
    assert not _is_question_clause('2.31 报量 2200或2400', False)


def _two_books():
    _, state = _send('25云岭02 2.34 bid')
    _, state = _send('91D 182991.SH 25云岭02 2.34/2.31 --/3200', 2, state, 'received')
    _, state = _send('25风泽01 2.48 bid', 3, state)
    _, state = _send('93D 182992.SH 25风泽01 2.48/2.45 --/3400', 4, state, 'received')
    _, state = _send('我问问', 5, state, 'received')
    a, b = loads_workflow_object(state, 'state')['inquiries']
    assert a['fields']['counter_yield_pct'] == 2.31 and b['fields']['counter_yield_pct'] == 2.45
    return a, b, state


def test_local_report_about_opposite_offer_is_not_an_instruction_to_sell():
    a, b, state = _two_books()
    notify, state = _send('ofr 32了', 6, state)
    assert notify['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    assert loads_workflow_object(state, 'state')['inquiries'] == [a, b]
    assert not notify['deal_results'] and not notify['quote_results']
    ack, state = _send('好的', 7, state, 'received')
    assert not ack['deal_results']
    first, other = loads_workflow_object(state, 'state')['inquiries']
    assert first['fields'] == a['fields'] and first['status'] == a['status']
    assert other == b


def test_split_counter_offer_reply_and_confirmed_take_must_share_one_bond():
    a, b, state = _two_books()
    _, state = _send('ofr 32了', 6, state)
    _, state = _send('好的', 7, state, 'received')
    waiting, state = _send('不行就点32', 8, state)
    assert not waiting['deal_results']
    _, state = _send('收到', 9, state, 'received')
    quote, state = _send('在问33，32了', 10, state, 'received')
    assert quote['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    size, state = _send('您看下 1800万', 11, state, 'received')
    assert size['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    first, other = loads_workflow_object(state, 'state')['inquiries']
    assert other == b
    f = first['fields']
    assert (f['our_direction'], f['yield_pct'], f['counter_yield_pct'], f['counter_volume_wan']) == ('bid', 2.34, 2.32, 1800)
    question, state = _send('32可以点吗', 12, state, 'received')
    assert not question['deal_results']
    accepted, state = _send('点了', 13, state)
    first, other = loads_workflow_object(state, 'state')['inquiries']
    assert accepted['message_analysis']['target_inquiry_ids'] == [a['inquiry_id']]
    assert other == b
    assert (first['fields']['yield_pct'], first['fields']['volume_wan']) == (2.32, 1800)
    assert first['status'] == 'matched'
    assert not accepted['deal_results']
