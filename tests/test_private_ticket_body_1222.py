"""自造私聊回单。买卖双方、价量和引用位置均限于本张单据。"""

import pytest

from huaxia.spot_bond_parser import norm_spot_text, parse_deal_tickets


_TERMS = '25农行永续01BC 明天+0 3000万,2.18%,净价100.10'
_PARTIES = '卖出方 星湖银行\n买入方 华夏合盈1号'
_NEXT = '另问 25招商永续02B ofr 2.29 2000万，能接吗'


def test_named_receipt_and_another_inquiry_stay_independent():
    raw = f'交易确认\n{_TERMS}\n{_PARTIES}\n{_NEXT}'
    offsets = []
    tickets, tail = parse_deal_tickets(raw, message_direction='received', ticket_positions=offsets)
    ticket, = tickets
    assert offsets == [raw.index(_TERMS)]
    assert len(tail) == len(raw)
    assert not tail[:raw.index(_NEXT)].strip()
    assert tail[raw.index(_NEXT):] == norm_spot_text(_NEXT)
    assert ticket['evidence_text'] == f'{_TERMS}\n{_PARTIES}'
    assert ticket['bond_name'] == '25农行永续01BC'
    assert ticket['bond_code'] is None
    assert ticket['seller_raw'] == ticket['counterparty_name'] == '星湖银行'
    assert ticket['buyer_raw'] == '华夏合盈1号'
    assert ticket['our_direction'] == 'bid'
    assert ticket['settlement_raw'] == '明天+0'
    assert (ticket['volume_wan'], ticket['yield_pct'], ticket['net_price']) == (3000, 2.18, 100.1)


def test_each_numbered_receipt_owns_its_parties_even_when_terms_repeat():
    raw = (f'【成交确认单】\n1) {_TERMS}\n{_PARTIES}\n'
           f'2) {_TERMS}\n买方：华夏合盈2号\n卖方\t星河银行\n{_NEXT}')
    tickets, tail = parse_deal_tickets(raw, message_direction='received')
    assert [(t['leg_no'], t['seller_raw'], t['buyer_raw']) for t in tickets] == [
        (1, '星湖银行', '华夏合盈1号'), (2, '星河银行', '华夏合盈2号'),
    ]
    assert all(t['our_direction'] == 'bid' and t['volume_wan'] == 3000 for t in tickets)
    assert tail == norm_spot_text(_NEXT)


@pytest.mark.parametrize(('enabled', 'side'), [(True, 'ofr'), (False, None)])
def test_only_enabled_party_contact_can_identify_own_seller_without_bond_code(enabled, side):
    profile = {'own_traders': [{'uin': 'test-01', 'name': '顾小青', 'enabled': enabled}]}
    raw = f'交易确认单：\n{_TERMS}\n卖方 晨光一号户 交易员姓名 顾小青\n买方 星湖银行'
    tickets, tail = parse_deal_tickets(raw, identity_profile=profile)
    ticket, = tickets
    assert ticket['our_direction'] == side
    assert ticket['seller_raw'] == '晨光一号户'
    assert ticket['counterparty_name'] == ('星湖银行' if enabled else None)
    assert not tail


@pytest.mark.parametrize('raw', [
    f'仅供参考\n{_TERMS}\n{_PARTIES}',
    f'交易确认\n如果明天合适 {_TERMS}\n{_PARTIES}',
    f'交易确认\n{_TERMS}\n卖方 星湖银行\n{_NEXT}\n买方 华夏合盈1号',
    f'交易确认\n{_TERMS}\n卖方 星湖银行\n买方 华夏合盈1号，待确认',
    f'交易确认\n{_TERMS}\n{_PARTIES}，能接吗',
    f'交易确认\n{_TERMS}\n卖方 星湖银行\n买方 25招商永续02B ofr 2.29 2000万',
    f'交易确认\n{_TERMS}\n买方 华夏合盈1号',
    f'交易确认\n{_TERMS.replace("3000万", "3,00万")}\n{_PARTIES}',
    f'交易确认\n{_TERMS},2.19%\n{_PARTIES}',
    f'交易确认\n{_TERMS},净价100.11\n{_PARTIES}',
])
def test_incomplete_negative_or_conflicting_body_is_not_a_trade(raw):
    assert parse_deal_tickets(raw) == ([], norm_spot_text(raw))


def test_coded_transfer_keeps_grouped_amount_exercise_and_price():
    raw = '25衡建02 257721.SH 面值2,000万，行权2.185%，净价101.287元 明天+0 星湖银行卖给华夏合盈1号 约定号211'
    tickets, tail = parse_deal_tickets(raw)
    ticket, = tickets
    assert not tail
    assert (ticket['bond_name'], ticket['bond_code'], ticket['market']) == ('25衡建02', '257721', 'SH')
    assert (ticket['volume_wan'], ticket['yield_pct'], ticket['net_price']) == (2000, 2.185, 101.287)
    assert ticket['is_exercise'] and ticket['agreement_no'] == '211'


def test_numbered_transfers_do_not_merge_by_identical_terms():
    raw = '\n'.join(f'{n}) 25农行永续01BC 3000万 2.24% 明天+0 星湖银行卖给华夏合盈{n}号'
                    for n in (1, 2))
    tickets, tail = parse_deal_tickets(raw)
    assert not tail
    assert [(t['leg_no'], t['buyer_raw']) for t in tickets] == [(1, '华夏合盈1号'), (2, '华夏合盈2号')]
