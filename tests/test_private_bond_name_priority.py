"""新报价续行更正和简称补齐不得覆盖异券或旧焦点。"""
import pytest
from huaxia import spot_bond_context as bc
from copy import deepcopy
A = '2621011.IB 26农行永续03A'
B = '2621021.IB 26工行永续06B'
C = '2621303.IB 26建行永续04A'

def step(s, text, direction='sent', **kw):
    n = 1 + (s or {}).get('turn_seq', 0)
    msg = dict(message_id='u' + str(n), conversation_id='case14', message_time=f'2026-12-23 10:{n:02d}:00', message_direction=direction, raw_text=text, counterparty_name='试验联系人')
    msg.update(kw)
    return bc.process_spot_message(msg, deepcopy(s))

def issues(res):
    return {i.get('code') for i in res['issues']}

def sent(text):
    return step(None, text)['state']

def order(q):
    return (q['fields'].get('bond_code'), q['fields'].get('market'), q['fields'].get('bond_name'), q['fields'].get('our_direction'), q['fields'].get('yield_pct'), q['fields'].get('volume_wan'))

def deal():
    x = step(None, A + ' 2.40 2800万 明天+0 华夏理财(华夏合盈65号) 出给 向阳银行(向阳专户5号)', 'received')['state']
    assert len(x['deals']) == 1 and x['deals'][0]['confirmation_stage'] == 'broker_ticket'
    return x

def quote(code):
    return '3.21Y ' + code + ' 2.38/2.37 1600/1900'

def prior(flag):
    return sent(C + ' BID 2.49 2300万') if flag else None

@pytest.mark.parametrize('earlier', [False, True])
def test_active_offer_reprice(earlier):
    s = prior(earlier)
    msg = A + ' BID 2.38 1600\n' + A + ' 价格改为2.35 数量改为2100'
    r = step(s, msg)
    out = r['state']
    assert not issues(r) and (not out['deals']) and (len(out['inquiries']) == (2 if earlier else 1))
    assert order(out['inquiries'][-1]) == ('2621011', 'IB', '26农行永续03A', 'bid', 2.35, 2100)
    assert out['inquiries'][-1]['version'] == 2
    if earlier:
        assert out['inquiries'][0] == s['inquiries'][0]

@pytest.mark.parametrize('earlier', [False, True])
@pytest.mark.parametrize('history', ['', '市场成交2.37 1800\n'])
def test_refresh_price_no_size(earlier, history):
    s = prior(earlier)
    msg = quote(A) + '\n' + history + 'OFR改到2.35'
    r = step(s, msg, 'received')
    out = r['state']
    assert len(out['quotes']) == 1 and (not out['deals']) and (not issues(r))
    f = out['quotes'][0]['fields']
    assert (f['bond_code'], f['ofr_yield_pct'], f.get('ofr_volume_wan'), f.get('volume_wan')) == ('2621011', 2.35, None, None)
    assert len(out['inquiries']) == int(earlier)
    if earlier:
        assert out['inquiries'][0] == s['inquiries'][0]

@pytest.mark.parametrize('base,content', [('2621011.IB', A), ('2621011.IB 26农行永续', '26农行永续03A')])
def test_finish_name(base, content):
    s = sent(base + ' OFR 2.39 1600万')
    x = s['inquiries'][0]
    r = step(s, '券名改为' + content, reply_to_message_id='u1')
    q = r['state']['inquiries']
    assert not issues(r) and len(q) == 1 and (q[0]['inquiry_id'] == x['inquiry_id'])
    assert order(q[0]) == ('2621011', 'IB', '26农行永续03A', 'ofr', 2.39, 1600)
    assert r['message_analysis']['intents'] == ['BOND_NAME_COMPLETED'] and (not r['state']['deals'])

@pytest.mark.parametrize('new', [B, A.replace('IB', 'SH'), A.replace('03A', '03B'), A.replace('农行', '工行'), A + ' 价格改为2.40'])
def test_name_unsafe(new):
    s = sent(A + ' OFR 2.39 1600万')
    r = step(s, '券名改为' + new, reply_to_message_id='u1')
    assert r['state']['inquiries'] == s['inquiries'] and (not r['state']['deals']) and (not r['amendment_results'])
    assert issues(r)

@pytest.mark.parametrize('wrong', [B, C, A.replace('IB', 'SH'), A.replace('03A', '03B'), A.replace('农行', '工行')])
def test_multiline_wrong_target(wrong):
    s = prior(True)
    r = step(s, A + ' BID 2.38 1600\n' + wrong + ' 价格改为2.35 数量改为2100')
    assert r['state']['inquiries'] == s['inquiries'] and (not r['amendment_results']) and (not r['state']['deals'])
    assert 'BOND_IDENTITY_CONFLICT' in issues(r)

@pytest.mark.parametrize('wrong', [B, A.replace('IB', 'SH'), A.replace('03A', '04A'), A.replace('2621011', '2621111')])
def test_keep_amount_guard(wrong):
    s = sent(A + ' OFR 2.39 1600万')
    r = step(s, wrong + ' 1600万改1300万')
    assert issues(r) and (not r['amendment_results']) and (s['inquiries'] == r['state']['inquiries'])

@pytest.mark.parametrize('msg,amount', [('改1450', 1450), ('改1450可以吗？', 2800), ('如果改1450', 2800)])
def test_amendment_requires_assertion(msg, amount):
    s = deal()
    r = step(s, msg, 'received')
    x = r['state']['deals']
    assert len(x) == 1 and x[0]['deal_id'] == s['deals'][0]['deal_id']
    assert order(x[0]) == ('2621011', 'IB', '26农行永续03A', 'ofr', 2.4, amount)
    assert bool(r['amendment_results']) == (amount != 2800)

@pytest.mark.parametrize('ref,valid', [('u1', True), ('u2', False)])
def test_explicit_ref_agreement(ref, valid):
    s = step(step(None, quote(A), 'received')['state'], quote(B), 'received')['state']
    r = step(s, '给你', reply_to_message_id=ref, target_quote_id=s['quotes'][0]['quote_id'])
    assert ('REFERENCE_TARGET_CONFLICT' in issues(r)) != valid
    assert r['state']['quotes'] == s['quotes']
    if valid:
        assert r['state']['inquiries'][0]['fields']['bond_code'] == '2621011'
    else:
        assert not r['state']['inquiries'] and (not r['state']['deals'])

@pytest.mark.parametrize('msg,size', [('成交两千万', 2000), ('成交2300万', 2300), ('成交两千五百万', None), ('成交2301万', None)])
def test_size_cap(msg, size):
    s = sent(A + ' OFR 2.49 2300万')
    r = step(s, msg, 'received')
    out = r['state']
    inq = out['inquiries'][0]
    if size:
        # 2026-12-23 裁决：现券按本次实成量一次结案（询价 volume_wan/filled_volume_wan 收口为实成量，余量归零），原报量保留在成交前快照。
        deal = out['deals'][0]
        assert deal['fields']['volume_wan'] == size
        assert deal['proposal_before_confirmation']['volume_wan'] == 2300
        assert inq['fields']['volume_wan'] == size
        assert inq['fields']['filled_volume_wan'] == size
        assert inq['fields']['remaining_volume_wan'] == 0
        assert inq['deal_locked'] is True
    else:
        assert inq['fields']['volume_wan'] == 2300
        assert not out['deals'] and (not inq['fields'].get('filled_volume_wan')) and ('DEAL_VOLUME_CONFLICT' in issues(r))

@pytest.mark.parametrize('msg,own,other,conflict', [('我方产品改为华夏合盈71号', '华夏合盈65号', '向阳专户5号', True), ('本方产品改为华夏合盈71号', '华夏合盈71号', '向阳专户5号', False), ('对方产品改为向阳专户8号', '华夏合盈65号', '向阳专户8号', False), ('我方产品改为向阳专户8号', '华夏合盈65号', '向阳专户8号', False)])
def test_party_product(msg, own, other, conflict):
    s = deal()
    r = step(s, msg, 'received')
    d = r['state']['deals'][0]
    assert d['deal_id'] == s['deals'][0]['deal_id'] and order(d) == order(s['deals'][0])
    assert (d['fields']['our_account_raw'], d['fields']['counterparty_account_raw']) == (own, other)
    assert ('DEAL_AMEND_TARGET_CONFLICT' in issues(r)) == conflict
