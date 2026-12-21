"""现券独立验收判据。只读取已提供的输入和结果，不改评测原始分数。"""
from __future__ import annotations

from collections import Counter
import re


def is_unsolicited_terminal_block(text):
    """只识别完整、独立的制式行。需在没有在谈询价和显式引用的接收场景调用。"""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) != 1 or re.search(r'请示|给你|给我|老板|问下|询价|约定号|成交单|买入方|卖出方|撤单', lines[0]):
        return False
    columns = (
        r'\d+(?:\.\d+)?[DMY]',
        r'(?<!\d)\d{6,9}\.(?:IB|SH|SZ|BJ)',
        r'主[/／]债|(?<![a-z])A{2,3}(?:[+-]|\b)',
        r'\d{1,2}:\d{2}:\d{2}',
        r'中债|中证|估值',
        r'(?:[─—–-]+|\d+\.\d+[%*]*)\s*[/／]\s*(?:[─—–-]+|\d+\.\d+)',
    )
    return all(re.search(pattern, lines[0], re.I) for pattern in columns)


def assert_split_allocations(before, result, instruction):
    """同批五单中的同券两单各落一个户，余量仅分配给同批尚无产品的其他成交。"""
    prior, after = before['deals'], result['state']['deals']
    assert len(prior) == len(after) == 7
    ids = [d['deal_id'] for d in prior]
    assert len(set(ids)) == 7 and [d['deal_id'] for d in after] == ids
    assert not any(d['fields'].get('agreement_no') for d in prior)
    assert sorted(Counter(d['source_message_id'] for d in prior).values()) == [1, 1, 5]
    assert all(d['source_message_id'] == prior[-1]['source_message_id'] for d in prior[2:])
    assert not result.get('deal_results') and not result.get('issues')

    locks = ('bond_code', 'market', 'bond_name', 'our_direction', 'volume_wan', 'yield_pct',
             'net_price', 'full_price', 'counterparty_name', 'settlement_raw')

    def locked(deal):
        return tuple(deal['fields'].get(key) for key in locks)

    assert [locked(d) for d in after] == [locked(d) for d in prior]
    assert locked(prior[4]) == locked(prior[5])
    assert prior[4]['inquiry_id'] == prior[5]['inquiry_id']
    assert prior[4]['fields']['volume_wan'] == 5000

    old_orders = {i['inquiry_id']: i for i in before['inquiries']}
    orders = {i['inquiry_id']: i for i in result['state']['inquiries']}
    assert len(old_orders) == 6 and old_orders.keys() == orders.keys()
    for key, old in old_orders.items():
        for field in ('filled_volume_wan', 'remaining_volume_wan', 'volume_wan', 'yield_pct', 'our_direction'):
            assert orders[key]['fields'].get(field) == old['fields'].get(field)
    # 前两笔来自更早的消息，最后一笔的父询价已经指定账户。
    assert old_orders[prior[-1]['inquiry_id']]['fields'].get('our_account_raw')
    for i in (0, 1, 6):
        assert after[i] == prior[i]
        key = prior[i]['inquiry_id']
        assert orders[key] == old_orders[key]

    changed = after[2:6]
    explicit = [d['fields']['our_account_raw'] for d in after[4:6]]
    remainder = after[2]['fields']['our_account_raw']
    assert len(set([*explicit, remainder])) == 3
    assert all(name and name in instruction for name in [*explicit, remainder])
    assert instruction.index(explicit[0]) < instruction.index(explicit[1]) < instruction.index(remainder)
    assert after[3]['fields']['our_account_raw'] == remainder
    for previous, current in zip(prior[2:6], changed):
        assert current['version'] == previous['version'] + 1
        fields = current['fields']
        part, = fields['account_allocations']
        assert fields['account_allocation_message_id'] == result['message_id']
        assert part['account'] == fields['our_account_raw']
        assert part['volume_wan'] == fields['volume_wan']
        assert bool(part.get('remainder')) == (part['account'] == remainder)
    target_orders = {d['inquiry_id'] for d in changed}
    assert len(target_orders) == 3
    for key in target_orders:
        expected = [d['fields']['account_allocations'][0] for d in changed if d['inquiry_id'] == key]
        fields = orders[key]['fields']
        assert fields['account_allocations'] == expected
        assert sum(p['volume_wan'] for p in expected) == fields['filled_volume_wan']

    amendments = result['amendment_results']
    assert len(amendments) == 7
    assert {a['deal_id'] for a in amendments if a['target_type'] == 'deal'} == set(ids[2:6])
    assert {a['inquiry_id'] for a in amendments if a['target_type'] == 'inquiry'} == target_orders
    assert all(a['source_message_id'] == result['message_id'] for a in amendments)
    assert all(op['field'] in {'our_account_raw', 'account_allocations'}
               for a in amendments for op in a['operations'])
    return {d['deal_id']: d['fields']['our_account_raw'] for d in changed}
