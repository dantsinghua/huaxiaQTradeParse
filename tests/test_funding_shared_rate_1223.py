"""多期限同价，报价不承接旧库存；后续只按对应档位取价。"""
from copy import deepcopy
import json

import pytest

from huaxia.context_workflow import prepare_context, contextual_result
from huaxia.workflow_wire import loads_workflow_object


def _msg(text, seq=1, side='sent', **controls):
    return dict(dict(message_id=f'synth-{seq}', conversation_id='test-desk', source_account_id='local',
                     message_direction=side, sender_id='local' if side=='sent' else 'other',
                     raw_text=text, source_text_complete=True, content_type='text', conversation_type='single',
                     message_time=f'2026-12-22T10:00:{seq:02d}+08:00', deal_condition_rule='oral_required'),
                **controls)


def _step(before, text, seq=1, side='sent', **controls):
    current = _msg(text, seq, side, **controls)
    result = prepare_context(json.dumps(current), json.dumps(before))
    return (result['fast'], loads_workflow_object(result['state_json'], 'state'),
            loads_workflow_object(result['result_json'], 'result'))


@pytest.mark.parametrize(('raw', 'side', 'direction', 'tenors', 'publication'), [
    ('1.66% 出隔夜、出7D 整量', 'sent', '出', ['1D', '7D'], True),
    ('1.66% 出7D、出隔夜 整量', 'sent', '出', ['7D', '1D'], True),
    ('1.66% 借隔夜、借7D 整量', 'sent', '借', ['1D', '7D'], True),
    ('1.66% 出7D，出14D', 'received', '借', ['7D', '14D'], False),
    ('1.66% 借7D 借14D', 'received', '出', ['7D', '14D'], False),
    ('1.66% 出7D、出14D、出21D 散量', 'sent', '出', ['7D', '14D', '21D'], True),
    ('1.66% 出借隔夜，出借7D', 'sent', '出', ['1D', '7D'], False),
    ('1.66% 融入隔夜、融入7D', 'sent', '借', ['1D', '7D'], True),
])
def test_rate_only_quotes_have_per_tenor_ids_and_only_current_evidence(raw, side, direction, tenors, publication):
    fast, state, result = _step({}, raw, side=side)
    assert fast == 'yes' and result['processing_status'] == 'ok'
    assert not state.get('deals') and not state['inquiries']
    offers = result['quote_results']
    assert [q['fields']['tenor'] for q in offers] == tenors
    assert len({q['quote_id'] for q in offers}) == len(tenors)
    for offer in offers:
        assert offer['fields']['funding_direction'] == direction
        assert offer['fields']['rate_pct'] == 1.66
        assert offer['fields'].get('amount_wan') is None and not offer['field_sources'].get('amount_wan')
        assert all(offer['field_sources'][k]['message_ids'] == ['synth-1']
                   for k in ('rate_pct', 'tenor', 'funding_direction'))
        # 原结构化语法已经接管的无量报价保留此前展示口径。
        assert bool(offer.get('publication')) == publication
    assert [q['intent'] for q in result['money_rows']] == ['行情' if publication else '询价'] * len(tenors)


@pytest.mark.parametrize('which', ['隔夜','7D'])
@pytest.mark.parametrize('reversed_order', [False, True])
def test_inventory_and_old_prices_are_not_copied_into_the_shared_rate(which, reversed_order):
    _, old, _ = _step({}, '出隔夜 1.2亿 1.55%')
    _, before, _ = _step(old, '出隔夜 2亿\n出7D 3亿', 2)
    previous = deepcopy(before['quotes'])
    assert len(previous)==3
    text = '1.66% 出7D、出隔夜 整量' if reversed_order else '1.66% 出隔夜、出7D 整量'
    fast, grouped, result = _step(before, text, 3)
    assert fast=='yes' and grouped['quotes'][:3] == previous
    assert len(grouped['quotes']) == 5
    expect = '1D' if which == '隔夜' else '7D'
    quote, = [q for q in result['quote_results'] if q['fields']['tenor']==expect]
    assert all(q['fields'].get('amount_wan') is None for q in result['quote_results'])
    fast, state, result = _step(grouped, '拿'+which+' 2000万', 4, 'received')
    assert fast=='yes' and result['processing_status']=='ok'
    inquiry, = state['inquiries']
    assert inquiry['fields']['amount_wan']==2000 and inquiry['fields']['rate_pct']==1.66
    assert inquiry['fields']['tenor']==expect and not inquiry['issues']
    assert inquiry['source_quote_id']==quote['quote_id']==inquiry['field_sources']['rate_pct']['quote_id']
    assert inquiry['field_sources']['rate_pct']['message_ids']==['synth-3']
    assert inquiry['field_sources']['amount_wan']['message_ids']==['synth-4']
    assert not state.get('deals')


@pytest.mark.parametrize(('target', 'extra', 'price', 'index'), [
    ('拿7D 2000万', {}, 1.89, 2),
    ('拿隔夜 5000万', {}, 1.66, 0),
    ('拿7D 2000万', {'reply_to_message_id':'synth-1'}, 1.66, 1),
    ('拿1亿', {'reply_to_message_id':'synth-1','target_ordinal':2}, 1.66, 1),
])
def test_later_quote_is_scoped_to_its_own_tenor_and_explicit_reference_wins(target,extra,price,index):
    _, group, _ = _step({}, '1.66% 出隔夜、出7D 整量')
    _, prior, _ = _step(group, '出7D 1.9亿 1.89%', 2)
    _, after, result = _step(prior, target, 3, 'received', **extra)
    assert result['processing_status']=='ok'
    inquiry, = after['inquiries']
    assert inquiry['fields']['rate_pct']==price
    assert inquiry['field_sources']['rate_pct']['quote_id']==prior['quotes'][index]['quote_id']


def test_contradictory_ordinal_cannot_use_other_leg():
    _, group, _ = _step({}, '1.66% 出隔夜、出7D 整量')
    _, after, result = _step(group, '拿7D 5000万', 2, 'received',
                              reply_to_message_id='synth-1', target_ordinal=1)
    assert result['processing_status']=='needs_clarification'
    assert not after['inquiries'] and not after.get('deals')


def test_same_price_with_explicit_shared_amount_keeps_second_quote():
    fast, group, result = _step({}, '今日出7D、14D 2亿 1.65%')
    assert fast=='yes' and [q['fields']['amount_wan']for q in result['quote_results']]==[20000,20000]
    _, state, result = _step(group,'拿14D 5000万',2,'received')
    inquiry, = state['inquiries']
    assert result['processing_status']=='ok'
    assert inquiry['fields']['rate_pct']==1.65 and inquiry['fields']['tenor']=='14D'
    assert inquiry['field_sources']['rate_pct']['quote_id']==group['quotes'][1]['quote_id']


@pytest.mark.parametrize('raw', [
    '1.66% 出7D、借14D', '1.66% 出7D、出7天 整量', '1.66% 出隔夜、出1D',
    '1.66% 出7D、出14D 单笔3亿起', '1.66% 出7D 2亿、出14D 3亿 整量',
    '1.66% 出隔夜、出7D 仅供参考', '1.66% 出隔夜、出7D 整量 4',
    '1.66% 出隔夜、出7D 整量 3bp','1.66% 出隔夜、出7D 1.65%',
    '1.66% 出7D、出14D 押国债','1.66% 出7D、出14D 只接银行',
    '1.66% 出7D、出14D 吗？','1.66% 出7D、出14D 暂不出',
    '1.66% 出7D、出14D 其中一档例外', '1.66% 出7D、出14D +1',
    '1.66% 出7D、出14D 3X','1.66% 出7D、出14D 先别报',
    '1.66% 出7D、出14D 历史', '1.66% 出7D、出14D 1.55% 整量',
    '1.66% 出7D 或 出14D', '1.66% 出7D 至 出14D',
])
def test_ambiguous_terms_are_not_promoted_to_unconditional_shared_rates(raw):
    _, state, result = _step({}, raw)
    assert not state.get('deals') and not state['inquiries']
    assert not result.get('quote_results')


def test_incomplete_current_source_cannot_create_group():
    _, state, result = _step({},'1.66% 出隔夜、出7D 整量',source_text_complete=False)
    assert not result.get('quote_results') and not state.get('quotes')


@pytest.mark.parametrize('mistake', ['omit', 'old_amount'])
def test_rule_grounding_wins_over_simulated_model_suggestion(mistake):
    _, st, _ = _step({},'出隔夜 2亿\n出7D 3亿')
    prior=deepcopy(st)
    current = _msg('1.66% 出隔夜、出7D 整量',2)
    suggestions=[]
    for tenor, amount in [('1D',20000),('7D',30000)]:
        terms=dict(tenor=tenor, funding_direction='出', rate_pct=1.66)
        if mistake=='old_amount':
            terms['amount_wan']=amount
        suggestions.append({'event_type':'quote','fields':terms})
    result=contextual_result(json.dumps({'events':suggestions}),json.dumps(current),json.dumps(st))
    after=loads_workflow_object(result['state_json'],'state')
    assert result['processing_status']=='ok' and after['quotes'][:2]==prior['quotes']
    assert len(after['quotes'])==4 and all(q['fields']['rate_pct']==1.66 and
                                          q['fields'].get('amount_wan') is None for q in after['quotes'][2:])
