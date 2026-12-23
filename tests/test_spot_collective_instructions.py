"""一对一现券场景。整组指令仅对可唯一界定的一组生效。"""
from datetime import datetime, timedelta

import pytest

from huaxia.spot_bond_context import process_spot_message

A = '26合成工控MTN001'
B = '26合成发电MTN002'
C = '26锦江供水MTN003'
QUOTES = [(f'{A} 102690001.IB bid 2.31 3500万', True), (f'{B} 102690002.IB bid 2.32 1600万', True)]
DONES = [(f'{A} 3500万 2.31 done', False), (f'{B} 1600万 2.32 done', False)]
TICKETS = (f'1221+0 102690001.IB {A} 3500 2.31 样例券商 to 华夏理财 约定号101\n'
           f'1221+0 102690002.IB {B} 1600 2.32 样例券商 to 华夏理财 约定号102')


def turn(state, text, sent=False, **extra):
    n = (state or {}).get('turn_seq', 0) + 1
    at = datetime(2026, 12, 21, 10, 0, 0) + timedelta(seconds=n * 8)
    payload = dict(message_id=f'm{n}', conversation_id='private-1', session_id='private-1',
                   message_direction='sent' if sent else 'received', sender_id='me' if sent else 'peer',
                   message_time=at.isoformat() + '+08:00', our_trader_name='测试甲', counterparty_name='测试乙',
                   counterparty_institution='样例券商', conversation_type='single', raw_text=text)
    payload.update(extra)
    return process_spot_message(payload, state)


def start(records):
    state = None
    for text, sent in records:
        state = turn(state, text, sent)['state']
    return state


def core(d):
    f = d['fields']
    return (d['deal_id'], d.get('trade_time'), d.get('trade_day'), d.get('status'),
            d.get('credited_volume_wan'), *(f.get(k) for k in (
                'bond_code', 'bond_name', 'our_direction', 'yield_pct', 'net_price', 'full_price',
                'counterparty_name', 'volume_wan', 'agreement_no')))


@pytest.mark.parametrize('words', ['都明天+0', '全部改清算明天+0', 'all 明天+0', '全都明日', '都明天',
                                   '两笔都明天交割', '这两笔清算都改到明天+0', '都改为今天+1'])
def test_settle_named_group_without_new_trade(words):
    before = start(QUOTES + DONES)
    assert len(before['deals']) == 2
    out = turn(before, words)
    assert [core(t) for t in out['deal_results']] == [core(t) for t in before['deals']]
    assert len(out['state']['deals']) == 2
    assert all(t['version'] == old['version'] + 1 for t, old in zip(out['state']['deals'], before['deals']))
    expected = '今天+1' if '今天' in words else '明天+0'
    # 2026-12-22/23 口径（AGENTS.md / docs/私聊主数据与整组操作-20261222.md 第 2 节）：
    # 成交阶段改清算只更新所选成交及其修订记录，保留原询价关联，不重写当时议价字段。
    for row in out['state']['deals']:
        assert row['fields']['delivery_date'] == '2026-12-22'
        assert row['fields']['settlement_raw'] == expected
    assert out['state']['inquiries'] == before['inquiries']
    analysis = out['message_analysis']
    revisions = analysis['deal_revisions']
    assert len({row['deal_id'] for row in revisions}) == 2
    assert not analysis['needs_llm_fallback']
    assert all(any(op['field'] == 'settlement_raw' and op['new_value'] == expected
                   for op in record['operations']) for record in revisions)
    assert len(analysis['target_inquiry_ids']) == 2
    replay = turn(out['state'], words)
    assert replay['state']['deals'] == out['state']['deals']
    assert not replay['amendment_results']
    ack = turn(out['state'], '好', True)
    assert [d['status'] for d in ack['message_analysis']['deal_revisions']] == ['confirmed', 'confirmed']
    assert not ack['deal_results']


def test_ticket_batch_product_quantity_and_account_role():
    s = start([(TICKETS, False)])
    original = [t['deal_id'] for t in s['deals']]
    assert len(original) == 2
    for command, key, value in [
        ('两笔产品都改为华夏合成1号', 'our_account_raw', '华夏合成1号'),
        ('全部对方产品改成云山基金9号', 'counterparty_account_raw', '云山基金9号'),
        ('all 数量都改成900万', 'volume_wan', 900),
        ('全部改到期', 'exercise_flag', '到期'),
    ]:
        result = turn(s, command, True)
        assert len(result['message_analysis']['deal_revisions']) == 2
        assert [t['deal_id'] for t in result['deal_results']] == original
        assert [t['fields'].get(key) for t in result['deal_results']] == [value, value]
        s = result['state']


@pytest.mark.parametrize('text', ['都改成2.45%', '两笔全改净价99.15', '都改债券', '都改方向', '都改机构为云山银行',
                                  '都改成卖出', '都改量0万', '都明天+0吗', '如果都改明天+0', '都不改明天+0',
                                  '不是都明天+0', '三笔都明天+0', '两笔都改量2000万，价格2.6',
                                  '都改明天+0，能行吗', '都改清算2月31日', '都改清算明天+0，除了第二笔'])
def test_no_partial_or_implicit_writes(text):
    before = start(QUOTES + DONES)
    after = turn(before, text)
    assert after['state']['deals'] == before['deals']
    assert after['state']['inquiries'] == before['inquiries']
    assert not (after['deal_results'] or after['amendment_results'])


def test_leave_earlier_trade_untouched_and_respect_explicit_groups():
    old = [(f'{C} 102690003.IB bid 2.55 2000万', True), ('done', False)]
    s = start(old + QUOTES + DONES)
    out = turn(s, '全部明天+0')
    assert len(s['deals']) == 3
    assert len(out['deal_results']) == 2
    assert out['state']['deals'][0] == s['deals'][0]
    bad = turn(s, '都明天+0', reply_to_message_id='missing')
    assert bad['state']['deals'] == s['deals']
    one = turn(s, '两笔都改明天+0', reply_to_message_id='m5')
    assert one['state']['deals'] == s['deals']
    quoted = start([(TICKETS, False)] + old)
    selected = turn(quoted, '全部明天+0', reply_to_message_id='m1')
    assert len(selected['deal_results']) == 2
    assert selected['state']['deals'][-1] == quoted['deals'][-1]


@pytest.mark.parametrize('marker', ['都done', '都成交了', 'ALL DONE', '全部成交', 'done all', '两笔都成交'])
def test_explicit_done_applies_to_each_open_lot(marker):
    state = start(QUOTES)
    result = turn(state, marker)
    assert len(result['deal_results']) == 2
    assert {t['inquiry_id'] for t in result['deal_results']} == {t['inquiry_id'] for t in state['inquiries']}
    assert {(d['fields']['volume_wan'], d['fields']['yield_pct']) for d in result['deal_results']} == {
        (3500.0, 2.31), (1600.0, 2.32)}
    assert not turn(result['state'], marker)['deal_results']
    assert not turn(state, marker, True)['deal_results']


def test_accept_then_group_done_and_no_other_targets():
    s = start(QUOTES)
    ack = turn(s, 'all')
    assert not ack['deal_results']
    confirmed = turn(ack['state'], '这两笔都done', True)
    assert len(confirmed['deal_results']) == 2
    assert not turn(ack['state'], '两笔都done')['deal_results']
    assert not turn(s, '三笔都done')['deal_results']
    assert not turn(s, '都done', reply_to_message_id='m1')['deal_results']


def test_day_speaker_and_new_order_are_hard_boundaries():
    s = start(QUOTES + DONES)
    for extra in [dict(message_time='2026-12-22T09:00:00+08:00'),
                  dict(message_time='2026-12-21T17:00:00+08:00'), dict(sender_id='alien')]:
        out = turn(s, '都明天+0', **extra)
        assert out['state']['deals'] == s['deals']
    new = turn(s, f'{C} 102690003.IB bid 2.55 2000万', True)['state']
    assert turn(new, '都明天+0')['state']['deals'] == s['deals']


def test_live_group_changes_are_not_deal_amendments():
    s = start(QUOTES)
    o = turn(s, '这两笔都明天+0')
    assert len(o['amendment_results']) == 2
    assert all(q['fields']['settlement_raw'] == '明天+0' for q in o['state']['inquiries'])
    assert not o['deal_results']
    o = turn(o['state'], '数量都改为1000万', True)
    assert all(q['fields']['volume_wan'] == 1000 and q['fields']['remaining_volume_wan'] == 1000
               for q in o['state']['inquiries'])
    assert len(o['amendment_results']) == 2
    assert not o['deal_results']


@pytest.mark.parametrize('command', ['全部成交，明天+0', '都明天+0成交', 'ALL DONE 明天+0'])
def test_simultaneous_close_and_clearing_keeps_one_version(command):
    result = turn(start(QUOTES), command)
    assert len(result['deal_results']) == 2
    assert all(d['version'] == 1 and d['fields']['delivery_date'] == '2026-12-22'
               for d in result['deal_results'])


@pytest.mark.parametrize('words', ['全要', 'all 要了', '两笔都收了', '两笔都点一下'])
def test_taking_counter_offers_precedes_separate_done(words):
    offers = [(f'ofr {A} 102690001.IB 2.31 3500万', False), (f'ofr {B} 102690002.IB 2.32 1600万', False)]
    accepted = turn(start(offers), words, True)
    assert not accepted['deal_results']
    assert len(accepted['state']['inquiries']) == 2
    assert all(i['status'] == 'matched' for i in accepted['state']['inquiries'])
    closed = turn(accepted['state'], '全部成交')
    assert len(closed['deal_results']) == 2


def test_collective_change_does_not_inherit_the_last_of_several_groups():
    s = start([(TICKETS, False), (TICKETS, False)])
    o = turn(s, '都清算明天+0')
    assert len(o['deal_results']) == len(o['message_analysis']['deal_revisions']) == 2
    assert len(o['state']['deals']) == 2
    assert not o['message_analysis']['llm_patch_allowed']


@pytest.mark.parametrize('words', ['都成交吗', '都不成交', '如果都成交', '都成交，如果没问题', '全部2000万done'])
def test_unconfirmed_phrase_does_not_close_a_single_active_order(words):
    s = start(QUOTES)
    o = turn(s, words)
    assert not o['deal_results']
    assert o['state']['inquiries'] == s['inquiries']


def test_cannot_apply_ambiguous_volume_or_price():
    s = start(QUOTES + DONES)
    for words in ('全部改成2.01', '全价改99', '都改为3000万但别改第一笔'):
        o = turn(s, words)
        assert o['state']['deals'] == s['deals']
        assert not o['deal_results']
    # 2026-12-23 口径（docs/私聊报价与成交上下文实施说明-20261223.md / test_private_group_edit_priority.py）：
    # 3–5 位整数量（如“都改成2000”）在可唯一确定的现券成交组上属于明确改量，逐笔改量且锁定价格与编号。
    amended = turn(s, '都改成2000')
    assert [d['deal_id'] for d in amended['state']['deals']] == [d['deal_id'] for d in s['deals']]
    assert [d['fields']['volume_wan'] for d in amended['state']['deals']] == [2000.0, 2000.0]
    assert [d['fields']['yield_pct'] for d in amended['state']['deals']] == [2.31, 2.32]
    assert [d['version'] for d in amended['state']['deals']] == [2, 2]


def test_stage_upgrade_uses_confirmations_not_unrelated_links():
    s = start(QUOTES + DONES)
    for source in s['sources'].values():
        source.pop('single_trade_id', None)
        source.pop('dialog_signature', None)
    o = turn(s, '都明天+0')
    assert len(o['message_analysis']['deal_revisions']) == 2
    s['message_quote_links']['m4'].append('another-quote')
    assert turn(s, '都明天+0')['state']['deals'] == s['deals']


def test_closed_order_invalidates_an_explicit_batch():
    batch = start([(TICKETS, False)])
    d = batch['deals'][0]
    cancelled = turn(batch, '撤单', target_quote_id=d['deal_id'])
    assert cancelled['state']['deals'][0]['status'] == 'withdrawn'
    for reference in ({}, {'reply_to_message_id': 'm1'}):
        result = turn(cancelled['state'], '全部改交割为明天+0', **reference)
        assert result['state']['deals'] == cancelled['state']['deals']
        assert not result['amendment_results']


def test_explicit_batch_different_account_roles_do_not_cross():
    before = start(QUOTES + DONES)
    for text, field in [('都改本方产品为华夏汇金98号', 'our_account_raw'),
                        ('全部对手产品换成泰峰基金8号', 'counterparty_account_raw')]:
        result = turn(before, text)
        assert len(result['deal_results']) == 2
        assert all(x['fields'].get(field) for x in result['deal_results'])
        before = result['state']
