"""先定标的、再判价量。对照真实私聊结构的自制变体，不读取历史数据。"""

import json
import pytest

from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


NAMES = (
    '25衡建02', '21LJZ优', 'GC和闽K1', '横琴17A1', 'G2连瑞3A', '24泉州江南PPN01B',
    '26ZC01A1', '26华能水电ABN001优', '25鲁虹桥MTN001(科创)', '25淮新Y2', '24万科MTN001',
    '25中信建投01', '25中证01', '25星港MTN100', '25星港MTN245', '25星港MTN2000',
)
INITIAL = '250201.IB 25国开01 ofr 2.18 2000万'
OTHER = '250202.IB 25国开02 ofr 2.23 3000万'


@pytest.mark.parametrize('raw,expected', [('1250', 1250), ('1250.00', 1250), ('3,500.25', 3500.25),
                                          ('1500.00', 1500), ('1125', 1125)])
@pytest.mark.parametrize('order', ('{} 2.18', '2.18 {}'))
def test_independent_price_and_unlabelled_quantity_preserve_the_bond(raw, expected, order):
    message = _message(1, '250201.IB 25国开01 ofr ' + order.format(raw))
    answer = prepare_spot_context(json.dumps(message))
    state = loads_workflow_object(answer['state_json'], 'state')
    inquiry, = state['inquiries']
    f = inquiry['fields']
    assert f['bond_name'] == '25国开01'
    assert (f['volume_wan'], f['yield_pct']) == (expected, 2.18)


def _message(n, raw, side='sent'):
    return dict(message_id=f'p{n}', conversation_id='priority', source_account_id='home',
                sender_id='home' if side == 'sent' else 'away', message_direction=side,
                message_time=f'2026-12-22T09:20:{n:02d}+08:00', conversation_type='single',
                our_trader_name='甲', counterparty_name='乙', content_type='text',
                source_text_complete=True, raw_text=raw, llm_enabled=False)


def _run(*messages):
    state = {}
    for n, body in enumerate(messages, 1):
        msg = _message(n, body) if isinstance(body, str) else _message(n, *body)
        output = process_spot_message(msg, state)
        state = output['state']
    return output


@pytest.mark.parametrize('name', NAMES)
@pytest.mark.parametrize('template', ('{name} ofr 2.18 2000万', 'ofr {name} 2.18 2000万',
                                      'ofr {name} 2.18 2k', 'ofr {name} 2,000万 2.18'))
def test_complete_instrument_is_immutable_inside_a_quote(name, template):
    msg = _message(1, template.format(name=name), 'received')
    out = prepare_spot_context(json.dumps(msg))
    state = loads_workflow_object(out['state_json'], 'state')
    item, = state['inquiries']
    f = item['fields']
    assert f['bond_name'] == name
    assert (f['counter_yield_pct'], f['counter_volume_wan']) == (2.18, 2000)
    assert not f.get('our_account_raw') and not f.get('counterparty_account_raw')
    assert not state.get('deals')


@pytest.mark.parametrize('subject', ('250201', '250201.IB', '25国开01'))
@pytest.mark.parametrize('edit,price,amount', (('改成2.21', 2.21, 2000), ('改成1250万', 2.18, 1250),
                                             (' 2000万改成1250万', 2.18, 1250)))
def test_explicit_instrument_wins_over_quantity_replacement_or_other_focus(subject, edit, price, amount):
    out = _run(INITIAL, OTHER, subject + edit)
    one, two = out['state']['inquiries']
    assert one['fields']['bond_code'] == '250201'
    assert (one['fields']['yield_pct'], one['fields']['volume_wan']) == (price, amount)
    assert (two['fields']['yield_pct'], two['fields']['volume_wan']) == (2.23, 3000)
    assert not out['state']['deals']


def test_other_bond_cannot_borrow_unique_quantity_context():
    out = _run(OTHER, '25国开01 3000万改成4000万')
    assert out['state']['inquiries'][0]['fields']['volume_wan'] == 3000
    assert not out['state']['deals']


@pytest.mark.parametrize('body', ('市场成交2.20 3000，现在2.21出1250万', '上笔成交2.20 3000 现在2.21出1250万'))
def test_historical_trade_cannot_take_quantity_or_price_of_a_new_offer(body):
    out = _run(INITIAL, (body, 'received'))
    item, = out['state']['inquiries']
    assert (item['fields']['counter_yield_pct'], item['fields']['counter_volume_wan']) == (2.21, 1250)
    assert not out['state']['deals']


def test_short_name_completion_keeps_original_quote_and_price():
    out = _run(('老板下午好，ofr 25衡建 2kw 2.185%行权请示', 'received'), ('25衡建02', 'received'))
    item, = out['state']['inquiries']
    assert item['fields']['bond_name'] == '25衡建02'
    assert item['fields']['counter_yield_pct'] == 2.185
    assert item['fields']['counter_volume_wan'] == 2000
    assert not item['fields'].get('yield_pct') and not out['state'].get('deals')


def test_old_and_new_quantity_still_require_matching_old_amount():
    for subject in ('250201', '25国开01'):
        out = _run(INITIAL, subject + ' 3000万改成1500万')
        item, = out['state']['inquiries']
        assert (item['fields']['yield_pct'], item['fields']['volume_wan']) == (2.18, 2000)
        assert not out['state'].get('deals')
