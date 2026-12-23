"""确认核对当前报价版本、原盘口、发言方和最后有效协商量。"""
import json
import pytest
from huaxia import spot_bond_context as bc
from copy import deepcopy
A = '2621011.IB 26农行永续03A'
B = '2621021.IB 26工行永续06B'

def step(s, body, who='sent', **kv):
    i = 1 + (s or {}).get('turn_seq', 0)
    m = {'message_id': 'q' + str(i), 'conversation_id': 'probe', 'message_time': f'2026-12-23 10:00:{i:02d}', 'message_direction': who, 'raw_text': body, 'counterparty_name': '实验甲', 'sender_id': 'u1' if who == 'sent' else 'u2'}
    m.update(kv)
    return bc.process_spot_message(m, deepcopy(s))

def replay(*turns):
    s = None
    for x in turns:
        side, text = x if type(x) == tuple else ('sent' if not s else 'received', x)
        s = step(s, text, side)['state']
    return s
sides = ('sent', 'received')

def echo(size=1600, new=None):
    s = replay(A + ' OFR 2.41 3600万', A + f' OFR 2.41 {size}万')
    if new is not None:
        s = step(s, f'要{new}万', 'received')['state']
    return s

def frozen(s):
    return json.loads(json.dumps(s))

def do(s, who, body='成交', **kwargs):
    return step(frozen(s), body, who, **kwargs)

def no_fill(s, r):
    assert not r['state']['deals'] and (not r['deal_results'])
    assert not any((x['fields'].get('filled_volume_wan') for x in r['state']['inquiries']))
    assert len(s['inquiries']) == len(r['state']['inquiries'])
    for a, b in zip(s['inquiries'], r['state']['inquiries']):
        for k in ('volume_wan', 'counter_volume_wan', 'yield_pct', 'counter_yield_pct', 'net_price', 'full_price', 'counter_net_price', 'counter_full_price'):
            assert a['fields'].get(k) == b['fields'].get(k)

def filled(r, vol, price, net=None, full=None):
    assert len(r['state']['deals']) == 1
    f = r['state']['deals'][0]['fields']
    assert (f.get('volume_wan'), f.get('yield_pct'), f.get('net_price'), f.get('full_price')) == (vol, price, net, full)

@pytest.mark.parametrize('who', sides)
@pytest.mark.parametrize('new', [None, 1100, 1600, 2100, 3600])
def test_749_volume_never_backfilled(who, new):
    s = echo(new=new)
    f = s['inquiries'][0]['fields']
    q = s['quotes'][0]['fields']
    assert (f['our_direction'], f['volume_wan'], f['counter_volume_wan']) == ('ofr', 3600, new or 1600)
    assert (q['quote_side'], q['bid_yield_pct'], q['bid_volume_wan'], q.get('ofr_volume_wan')) == ('bid', 2.41, 1600, None)
    r = do(s, who)
    filled(r, new or 1600, 2.41)
    assert r['state']['quotes'][0]['fields'] == q
    assert r['state']['inquiries'][0]['fields']['counter_market_bid_volume_wan'] == 1600

@pytest.mark.parametrize('who', sides)
@pytest.mark.parametrize('new', [1200, 2400])
def test_over_limit(who, new):
    s = echo(new=new)
    r = do(s, who, f'成交{new + 10}万')
    no_fill(s, r)
    assert 'DEAL_VOLUME_CONFLICT' in r['message_analysis']['gate_reasons']

@pytest.mark.parametrize('who', sides)
def test_wrong_reference(who):
    s = echo(new=2100)
    for args in ({'reply_to_message_id': 'q1'}, {'reply_to_message_id': 'q2'}, {'target_quote_id': 'invalid'}, {'reply_to_message_id': 'na'}):
        no_fill(s, do(s, who, **args))
    for args in ({'reply_to_message_id': 'q3'}, {'target_quote_id': s['quotes'][0]['quote_id']}):
        filled(do(s, who, **args), 2100, 2.41)

@pytest.mark.parametrize('who', sides)
@pytest.mark.parametrize('scenario', ['withdraw-original', 'withdraw-quote', 'withdraw-negotiated', 'cancelled', 'expired', 'superseded', 'pending-ask', 'version', 'rollover'])
def test_stale_source(who, scenario):
    s = echo(new=2100)
    if scenario.startswith('withdraw'):
        key = {'withdraw-original': 'q1', 'withdraw-quote': 'q2', 'withdraw-negotiated': 'q3'}[scenario]
        s['sources'][key]['withdrawn'] = True
    elif scenario == 'version':
        s['inquiries'][0]['source_quote_version'] = 5
    elif scenario == 'pending-ask':
        s['inquiries'][0]['has_pending_ask'] = True
    elif scenario == 'rollover':
        s['quotes'][0]['updated_message_id'] = 'other'
    else:
        s['quotes'][0]['status'] = scenario
    no_fill(s, do(s, who))

@pytest.mark.parametrize('who', sides)
def test_fresh_version(who):
    s = echo()
    s = step(s, A + ' OFR 2.41 2200万', 'received')['state']
    assert s['quotes'][0]['version'] == 2
    filled(do(s, who), 2200, 2.41)

@pytest.mark.parametrize('who', sides)
def test_independent_price_and_quantity(who):
    s = replay(A + ' BID 净价101.15 3200万', '全价102.33 1200万')
    filled(do(s, who), 3200 if who == 'received' else 1200, None, 101.15 if who == 'received' else None, 102.33 if who == 'sent' else None)
    s = replay(('received', A + ' OFR 净价101.15 3200万'), ('sent', '全价102.33 1200万'))
    filled(do(s, who), 3200 if who == 'sent' else 1200, None, 101.15 if who == 'sent' else None, 102.33 if who == 'received' else None)

@pytest.mark.parametrize('who', sides)
def test_independent_yield_and_quantity(who):
    s = replay(A + ' BID 2.41 3200万', '2.37 1200万')
    filled(do(s, who), 3200 if who == 'received' else 1200, 2.41 if who == 'received' else 2.37)
    s = replay(('received', A + ' OFR 2.41 3200万'), ('sent', '2.37 1200万'))
    filled(do(s, who), 3200 if who == 'sent' else 1200, 2.41 if who == 'sent' else 2.37)

@pytest.mark.parametrize('body', ['1200万', '最多1200万', '客户目前只有1200万', '客户目前只有2.30 1200万', '客户目前只有1200万，价格2.30'])
def test_no_counter_firm(body):
    s = replay(A + ' BID 2.41 3200万', body)
    no_fill(s, do(s, 'received'))

@pytest.mark.parametrize('body', ['客户目前只有600万', '客户目前只有1200万', '改量为600万', '改量为1200万'])
def test_updated_unpriced_cap(body):
    s = replay(A + ' BID 2.41 3200万', '2.37 1200万', body)
    no_fill(s, do(s, 'received'))

@pytest.mark.parametrize('qty', ['1200万', '最多1200万'])
def test_mirrored_limited_size(qty):
    s = replay(('received', A + ' OFR 2.41 3200万'), ('sent', qty))
    no_fill(s, do(s, 'sent'))

def test_sender_changed():
    for s in (echo(), echo(new=2100), replay(A + ' BID 净价101.15 3200万', '全价102.33 1200万')):
        no_fill(s, do(s, 'received', sender_id='u3'))

def test_current_quote_does_not_authorize_capped_self_acceptance():
    for body in ('最多1000万', '只要1000万', '客户目前只有1000万'):
        s = step(echo(), body, 'received')['state']
        no_fill(s, do(s, 'received'))
        filled(do(s, 'sent'), 1000, 2.41)
