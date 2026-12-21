"""私聊多单独立合成。7 条、22 笔为本门设计计数，未读取用户原始案例。"""
from __future__ import annotations

from dataclasses import dataclass, replace
import json

import pytest

from huaxia.spot_bond_workflow import prepare_spot_context
from huaxia.workflow_wire import loads_workflow_object


@dataclass(frozen=True)
class Receipt:
    code: str
    name: str
    rate: float
    quantity: int
    side: str
    other: str
    own_product: str
    other_product: str
    agreement: str | None

    def render(self, *, split=False):
        number = f' 约定号{self.agreement}' if self.agreement else ''
        terms = f'{self.code}.SH {self.name} {self.rate}% {self.quantity}万 12.21+0{number}'
        own = f'华夏理财 账户：{self.own_product}'
        peer = f'{self.other} 账户：{self.other_product}'
        seller, buyer = (peer, own) if self.side == 'bid' else (own, peer)
        sep = '\n' if split else ' '
        return sep.join((terms, f'卖出方：{seller}', f'买入方：{buyer}'))


def _reference(security, desk, *, side='bid', agreement=None):
    firms = ('远湾证券', '左林基金', '东原银行', '星桥证券', '青恒理财')
    return Receipt(
        code=str(258100 + security), name=f'26澄江{security:02d}',
        rate=round(2.10 + security * .003, 3), quantity=1100 + security * 100,
        side=side, other=firms[desk], own_product=f'华夏理财合盈{30 + desk}号',
        other_product=f'瑞风精选{60 + desk}号', agreement=agreement,
    )


# 重用四项仅说明需要区分单据来源，不能单凭它将同一段的独立单据合并。
SAME_TERMS = _reference(3, 0, agreement='678303')
ENVELOPES = (
    (_reference(1, 0, agreement='678301'), _reference(1, 1, agreement='678301')),
    tuple(_reference(2, 2, agreement=str(678320 + i)) for i in range(3)),
    tuple(replace(SAME_TERMS, own_product=f'华夏理财合盈{71 + i}号') for i in range(4)),
    (_reference(4, 1), _reference(4, 1)),
    tuple(_reference(5 + i, i, side='ofr' if i % 2 else 'bid', agreement=str(678350 + i)) for i in range(5)),
    tuple(_reference(10, i) for i in range(3)),
    tuple(_reference(11 + i, 4 - i, side='ofr' if i != 1 else 'bid') for i in range(3)),
)


def _parse(n, text, state=None, *, speaker='received'):
    message = {
        'message_id': f'multi-{n}', 'conversation_id': 'private-multi-case',
        'message_time': f'2026-12-21T11:25:{n:02d}+08:00', 'message_direction': speaker,
        'sender_id': 'private-broker' if speaker == 'received' else 'private-owner',
        'source_account_id': 'private-owner', 'conversation_type': 'single',
        'raw_text': text, 'content_type': 'text', 'llm_enabled': False,
    }
    packed = prepare_spot_context(json.dumps(message), json.dumps(state or {}))
    assert packed['fast'] == 'yes' and packed['processing_status'] != 'security_blocked'
    return loads_workflow_object(packed['result_json'], 'result'), loads_workflow_object(packed['state_json'], 'state')


def _text(group, *, split=False):
    return '\n'.join(f'{index}) {item.render(split=split)}' for index, item in enumerate(group, 1))


def _check_deal(deal, expected):
    fields = deal['fields']
    assert deal['version'] == 1 and deal['status'] == 'confirmed'
    assert (fields['bond_code'], fields['market'], fields['bond_name']) == (expected.code, 'SH', expected.name)
    assert (fields['yield_pct'], fields['volume_wan']) == (expected.rate, expected.quantity)
    assert fields['our_direction'] == expected.side
    assert fields['counterparty_name'] == expected.other
    assert fields['our_account_raw'] == expected.own_product
    assert fields['counterparty_account_raw'] == expected.other_product
    assert fields.get('agreement_no') == expected.agreement


@pytest.mark.parametrize('index', range(7))
def test_distinct_receipts_keep_each_side_and_account_and_are_idempotent(index):
    expected = ENVELOPES[index]
    text = _text(expected, split=index == 4)
    result, state = _parse(1, text)
    deals = result['deal_results']
    assert len(deals) == len(expected) == len(state['deals'])
    ids = [d['deal_id'] for d in deals]
    assert len(set(ids)) == len(expected)
    assert not result['amendment_results']
    rows = [r for r in result['business_rows'] if r.get('deal_id')]
    assert [row['deal_id'] for row in rows] == ids
    for item, stored, returned in zip(expected, state['deals'], deals):
        _check_deal(stored, item)
        _check_deal(returned, item)
        assert stored['deal_id'] == returned['deal_id']
    replay, repeated = _parse(2, text, state)
    assert repeated['deals'] == state['deals']
    assert not replay['amendment_results']
    assert not replay['deal_results']
    assert not any(r.get('deal_id') for r in replay['business_rows'])


def test_seven_private_messages_create_exactly_twenty_two_distinct_deals():
    state = {}
    ids = set()
    assert [len(group) for group in ENVELOPES] == [2, 3, 4, 2, 5, 3, 3]
    for number, batch in enumerate(ENVELOPES, 1):
        prior = state.get('deals', [])
        result, state = _parse(number, _text(batch, split=number == 5), state)
        assert state['deals'][:len(prior)] == prior
        assert len(result['deal_results']) == len(batch)
        for expected, actual in zip(batch, result['deal_results']):
            _check_deal(actual, expected)
            assert actual['deal_id'] not in ids
            ids.add(actual['deal_id'])
    assert len(state['deals']) == len(ids) == 22
    snapshot = state['deals']
    for number, batch in enumerate(ENVELOPES, 8):
        repeated, state = _parse(number, _text(batch, split=number == 12), state)
        assert not repeated['amendment_results'] and not repeated['deal_results']
        assert state['deals'] == snapshot


def test_single_three_line_document_is_not_three_trades():
    example = _reference(8, 1, side='ofr', agreement='690834')
    result, state = _parse(1, example.render(split=True))
    assert len(result['deal_results']) == len(state['deals']) == 1
    _check_deal(state['deals'][0], example)


@pytest.mark.parametrize('one_message', [True, False])
def test_same_trade_missing_product_receives_one_supplement_and_no_second_fill(one_message):
    quote = '256819.SH 26云坪05 bid 2.176 2400万'
    header = '256819.SH 26云坪05 2.176% 2400万 12.21+0 远湾证券 出给 华夏理财'
    first = header + ' 约定号782411'
    complete = header + '合盈37号 约定号782411'
    _, initial = _parse(1, quote, speaker='sent')
    if one_message:
        result, after = _parse(2, first + '\n' + complete, initial)
    else:
        _, booked = _parse(2, first, initial)
        result, after = _parse(3, complete, booked)
        assert after['deals'][0]['deal_id'] == booked['deals'][0]['deal_id']
    deal, = after['deals']
    assert deal['fields']['our_account_raw'] == '华夏理财合盈37号'
    assert deal['version'] == 2
    assert len(result['amendment_results']) == 1
    inquiry, = after['inquiries']
    assert inquiry['inquiry_id'] == deal['inquiry_id']
    assert (inquiry['fields']['filled_volume_wan'], inquiry['fields']['remaining_volume_wan']) == (2400, 0)
    replay, again = _parse(4, complete, after)
    assert again['deals'] == after['deals']
    assert not replay['amendment_results']
    assert again['inquiries'][0]['fields']['filled_volume_wan'] == 2400


def test_two_identical_terms_with_separate_agreements_debit_once_each():
    first, second = ENVELOPES[1][:2]
    total = first.quantity + second.quantity
    _, start = _parse(1, f'{first.code}.SH {first.name} bid {first.rate} {total}万', speaker='sent')
    raw = _text([first, second])
    _, booked = _parse(2, raw, start)
    inquiry, = booked['inquiries']
    assert len(booked['deals']) == 2 and all(d.get('inquiry_id') == inquiry['inquiry_id'] for d in booked['deals'])
    assert inquiry['fields']['filled_volume_wan'] == total
    assert inquiry['fields']['remaining_volume_wan'] == 0
    result, replay = _parse(3, raw, booked)
    assert not result['deal_results'] and not result['amendment_results']
    assert replay['deals'] == booked['deals']
    assert replay['inquiries'][0]['fields']['filled_volume_wan'] == total
