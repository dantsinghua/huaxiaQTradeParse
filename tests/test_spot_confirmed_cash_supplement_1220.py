"""现金价按来源进入单笔成交或询价的关联盘口。"""
from copy import deepcopy

import pytest

from huaxia.bond_parser import business_view
from huaxia.spot_bond_context import process_spot_message


def _ticket(previous=None, *, cash="", rate="2.13", speed="0", amount=3000, number="731"):
    prior = (previous or {}).get("state")
    idx = 1 + (prior or {}).get("turn_seq", 0)
    return process_spot_message({
        "conversation_id": "receipt-supplement",
        "message_id": f"receipt-{idx}",
        "message_time": f"2025-07-10T10:{idx:02d}:00+08:00",
        "message_direction": "received",
        "counterparty_institution": "中信建投",
        "raw_text": (f"0710+{speed} 2.50Y 258387.SH 25沪临Y1 {rate}行权 {amount} {cash} "
                     f"中信建投 to 华夏理财 约定号{number}"),
    }, prior)


@pytest.mark.parametrize("label,field", [("净价", "net_price"), ("全价", "full_price")])
@pytest.mark.parametrize("speed", ["0", "1"])
def test_receipt_adds_cash_once_without_repricing_or_new_fill(label, field, speed):
    first = _ticket()
    original, = first["deal_results"]
    assert original["fields"].get(field) is None
    assert original["fields"]["yield_pct"] == 2.13
    second = _ticket(first, cash=label + "100.0123", speed=speed)
    updated, = second["deal_results"]
    assert updated["deal_id"] == original["deal_id"]
    assert updated["version"] == 2
    assert updated["fields"][field] == 100.0123
    assert updated["fields"]["settlement_raw"].endswith("+" + speed)
    assert updated["confirmation_chain"] == original["confirmation_chain"]
    for key in ("our_direction", "volume_wan", "yield_pct", "bond_code", "agreement_no"):
        assert updated["fields"][key] == original["fields"][key]
    assert updated.get("credited_volume_wan") == original.get("credited_volume_wan")
    assert second["state"]["deals"] == [updated]
    change, = second["amendment_results"]
    assert change["target_type"] == "deal" and change["deal_id"] == updated["deal_id"]
    op, = [x for x in change["operations"] if x["field"] == field]
    assert op["operation"] == "set" and op["old_value"] is None and op["new_value"] == 100.0123
    third = _ticket(second, cash=label + "100.0123", speed=speed)
    assert third["state"]["deals"] == [updated]
    assert not third["deal_results"] and not third["amendment_results"]


@pytest.mark.parametrize("changed", [
    {"rate": "2.15"}, {"amount": 4000}, {"number": "811"},
])
def test_distinct_ticket_cannot_fill_another_orders_missing_price(changed):
    first = _ticket()
    second = _ticket(first, cash="净价100.1234", **changed)
    old, new = second["state"]["deals"]
    assert old == first["state"]["deals"][0]
    assert old["deal_id"] != new["deal_id"]
    assert old["fields"].get("net_price") is None
    assert new["fields"]["net_price"] == 100.1234


@pytest.mark.parametrize("cash", ["净价101", "全价100.0123"])
def test_match_yield_allows_missing_full_price_but_different_net_price_is_independent(cash):
    first = _ticket(cash="净价100.0123")
    second = _ticket(first, cash=cash)
    if cash.strip().startswith('全价'):
        # 两单收益率一致，后单只补全价，已锁定的净价仍取首单。
        prior, = first['state']['deals']
        revised, = second['state']['deals']
        assert revised['deal_id'] == prior['deal_id']
        assert revised['version'] == prior['version'] + 1
        assert prior['fields']['yield_pct'] is not None and prior['fields']['net_price'] is not None
        assert prior['fields'].get('full_price') is None
        assert revised['fields']['full_price'] == float(cash.strip().removeprefix('全价'))
        for key in ('yield_pct', 'net_price', 'our_direction', 'bond_code', 'volume_wan'):
            assert revised['fields'][key] == prior['fields'][key]
        revision, = second['amendment_results']
        operation, = revision['operations']
        assert operation['field'] == 'full_price' and operation['old_value'] is None
        assert operation['new_value'] == revised['fields']['full_price']
        assert all(x['code'] != 'DEAL_AGREEMENT_REUSED' for x in second['issues'])
        again = _ticket(second, cash=cash)
        assert [d['version'] for d in again['state']['deals']] == [revised['version']]
        assert not again['amendment_results']
        return
    original, other = second["state"]["deals"]
    assert original == first["state"]["deals"][0]
    assert other["deal_id"] != original["deal_id"]
    assert any(x["code"] == "DEAL_AGREEMENT_REUSED" for x in second["issues"])


@pytest.mark.parametrize("side", ["bid", "ofr"])
@pytest.mark.parametrize("price,form", [("net_price", "净价"), ("full_price", "全价")])
def test_only_the_matching_market_leg_is_displayed(side, price, form):
    fields = {"bond_code": "258387", "market": "SH", "counter_market_quote_id": "q",
              "counter_market_quote_side": side, "counter_market_source_message_id": "m",
              f"counter_market_{side}_volume_wan": 3000}
    inquiry = {"related_quote_ids": ["q"], "fields": fields}
    quote = {"quote_id": "q", "message_direction": "received", "status": "active",
             "fields": {"bond_code": "258387", "market": "SH", "quote_side": side, price: 99.1234}}
    before = deepcopy(inquiry)
    key = f"counter_market_{side}_price"
    legs = business_view._inquiry_market_legs(inquiry, [quote], "m")
    assert legs[key] == 99.1234
    assert legs[f"counter_market_{side}_type"] == form
    assert legs["counter_market_bid_price" if side == "ofr" else "counter_market_ofr_price"] is None
    assert inquiry == before
    for altered in [
        {**quote, "quote_id": "other"},
        {**quote, "message_direction": "sent"},
        {**quote, "status": "cancelled"},
        {**quote, "fields": {**quote["fields"], "market": "SZ"}},
        {**quote, "fields": {**quote["fields"], "quote_side": "both"}},
        {**quote, "fields": {**quote["fields"], "yield_pct": 2.31}},
        {**quote, "fields": {**quote["fields"], "market_prices": {side: {"risk": "PENDING"}}}},
    ]:
        assert business_view._inquiry_market_legs(inquiry, [altered], "m")[key] is None
    assert business_view._inquiry_market_legs(inquiry, [quote], "other")[key] is None
    assert business_view._inquiry_market_legs(inquiry, [quote, quote], "m")[key] is None
    assert business_view._inquiry_market_legs({**inquiry, "related_quote_ids": []}, [quote], "m")[key] is None
