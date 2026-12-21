"""同日私聊的整组指令，基于合成资金询价逐步运行。"""
import copy
import json

import pytest

from huaxia.context_workflow import prepare_context, contextual_result
from huaxia.workflow_wire import loads_workflow_object


def step(turn, text, previous=None, *, received=False, **extra):
    msg = dict(message_id=f'm{turn}', source_account_id='self', conversation_id='funds-group',
               message_direction='received' if received else 'sent', sender_id='peer' if received else 'ours',
               message_time=f'2026-12-31T09:0{turn}:00+08:00', raw_text=text, source_text_complete=True,
               content_type='text', conversation_type='private', deal_condition_rule='oral_required')
    msg.update(extra)
    out = prepare_context(json.dumps(msg), json.dumps(previous or {}))
    if out['fast'] != 'yes':
        out = contextual_result('{"events":[]}', out['message_json'], out['state_json'],
                                out['master_data_json'], out['security_base_state_json'])
    result = loads_workflow_object(out['result_json'], 'result')
    result['state'] = loads_workflow_object(out['state_json'], 'state')
    return result


def pair():
    first = step(1, '华夏合盈46号出7D 5000万 1.80%')['state']
    state = step(2, '另起一笔华夏合盈43号出14D 7000万 1.90%', first)['state']
    assert len(state['inquiries']) == 2 and not state.get('deals')
    return state


@pytest.mark.parametrize('words', ['都成交', '全部成交', '全成交', 'all done', 'ALL成交', '两笔都成交'])
def test_group_direct_confirmation(words):
    state = pair()
    result = step(3, words, state, received=True)
    assert len(result['deal_results']) == 2
    assert {i['inquiry_id'] for i in result['deal_results']} == {i['inquiry_id'] for i in state['inquiries']}
    assert all(d['confirmation_stage'] == 'oral_done' for d in result['deal_results'])
    assert len(step(4, words, result['state'], received=True)['state']['deals']) == 2


@pytest.mark.parametrize('proposal,reply', [('都要','好'), ('全要了','全部'), ('all给你','都'), ('都点你','All'),
                                            ('都给你', '全部都可以'), ('这两笔全要', 'all OK')])
def test_only_other_party_may_accept_the_group(proposal, reply):
    offered = step(3, proposal, pair())
    assert not offered['deal_results']
    assert not step(4, reply, offered['state'])['deal_results']
    accepted = step(4, reply, offered['state'], received=True)
    assert len(accepted['deal_results']) == 2
    assert not step(4, '全成交', offered['state'])['deal_results']
    assert not step(4, '金额OK', offered['state'], received=True)['deal_results']


@pytest.mark.parametrize('words', ['全', '都', 'all', '全价', '都没成交', '全部不成交', '如果明天利率不变，都成交',
                                   '都成交吗？', '三笔都成交', '全部改量', '都改户', 'all good', '全部不了',
                                   '都明天看看', '都明天吗？', '全今天可以吗', '如果都明日', '明天再说', '都T'])
def test_non_action_or_conflicting_scope_never_changes_terms(words):
    prior = pair()
    result = step(3, words, prior, received=True)
    assert not result.get('deal_results')
    assert [i['fields'] for i in result['state']['inquiries']] == [i['fields'] for i in prior['inquiries']]


@pytest.mark.parametrize('action,field,expected', [
    ('全部金额改为3000万', 'amount_wan', 3000), ('全改3000万', 'amount_wan', 3000),
    ('all改成1.72%', 'rate_pct', 1.72), ('利率都改为1.72%', 'rate_pct', 1.72),
    ('全部改为5D', 'tenor', '5D'), ('本方产品户都改为华夏合盈68号', 'our_account_raw', '华夏合盈68号'),
    ('都对方户改为合成基金8号', 'counterparty_account_raw', '合成基金8号'),
    ('我方产品都改为华夏合盈69号', 'our_account_raw', '华夏合盈69号'),
    ('全部对方产品改为合成基金9号', 'counterparty_account_raw', '合成基金9号'),
])
def test_explicit_updates_apply_to_both_or_neither(action, field, expected):
    original = pair()
    after = step(3, action, original)
    assert [i['fields'][field] for i in after['state']['inquiries']] == [expected, expected]
    assert len(after['changes']) == 2 and not after['deal_results']
    assert all(i['field_sources'][field]['message_ids'] == ['m3'] for i in after['state']['inquiries'])
    held = copy.deepcopy(original)
    held['blocked_inquiries'] = {held['inquiries'][-1]['inquiry_id']: 'm2'}
    refused = step(3, action, held)
    assert [i['fields'] for i in refused['state']['inquiries']] == [i['fields'] for i in original['inquiries']]


@pytest.mark.parametrize('words,raw,basis,speed', [
    ('都明天+0','明天+0','2027-01-01','T+0'), ('都今天+1','今天+1','2026-12-31','T+1'),
    ('ALL 改成 T+1','T+1','2026-12-31','T+1'), ('全部清算改为T+0','T+0','2026-12-31','T+0'),
    ('都明天','明天','2027-01-01','T+0'), ('都明日','明日','2027-01-01','T+0'),
    ('全今天','今天','2026-12-31','T+0'), ('清算全改为今日','今日','2026-12-31','T+0'),
])
def test_collective_settlement_persists_date_and_speed(words, raw, basis, speed):
    prior = pair()
    opened = step(3, '全部成交', prior, received=True)['state']
    result = step(4, words, opened)
    assert result['state']['business_date'] == '2026-12-31'
    assert len(result['state']['deals']) == 2
    assert [d['deal_id'] for d in result['state']['deals']] == [d['deal_id'] for d in opened['deals']]
    assert len(result['deal_results']) == 2
    assert len(result['business_rows']) == 4
    assert {v['deal_id'] for v in result['business_rows'] if v['deal_id']} == {d['deal_id'] for d in opened['deals']}
    assert {v['inquiry_id'] for v in result['business_rows'] if not v['deal_id']} == {i['inquiry_id'] for i in opened['inquiries']}
    for view in result['business_rows']:
        assert view['settlement_speed'] == speed
        assert view['settlement_raw'] == raw and view['settlement_base_date'] == basis
    for row in result['state']['inquiries'] + result['state']['deals']:
        f = row['fields']
        assert f['settlement_speed'] == speed and f['settlement_raw'] == raw
        assert f['settlement_base_date'] == basis


def test_settlement_change_on_open_inquiries_preserves_base_date_in_business_view():
    result = step(3, '都明日', pair(), received=True)
    assert not result.get('deal_results')
    assert len(result['business_rows']) == 2
    assert all(row['settlement_raw'] == '明日' and row['settlement_speed'] == 'T+0'
               and row['settlement_base_date'] == '2027-01-01' for row in result['business_rows'])


def test_group_does_not_expand_across_dates_references_or_unusable_records():
    prior = pair()
    original = [i['fields'] for i in prior['inquiries']]
    for opts in ({'reply_to_message_id':'m1'}, {'conversation_type':'group'},
                 {'reply_to_message_id':'m1', 'message_time':'2027-01-01T09:00:00+08:00'},
                 {'source_text_complete':False}):
        result = step(3, '全部成交', prior, received=True, **opts)
        assert not result.get('deal_results')
        assert [i['fields'] for i in result['state']['inquiries']] == original
    assert not step(3, '全部成交', prior)['deal_results']
    assert not step(3, '全部成交', None, received=True)['deal_results']
    updated = step(3, '全部改为3000万', prior, reply_to_message_id='m1')
    assert [i['fields'] for i in updated['state']['inquiries']] == original


def test_message_from_other_party_is_not_automatically_their_proposal():
    state = step(3, '我先问问', pair(), received=True)['state']
    assert not step(4, '都成交', state)['deal_results']


def test_collective_ack_cannot_approve_modified_targets():
    state = step(3, '都要', pair())['state']
    state['inquiries'][1]['version'] += 1
    result = step(4, '好的', state, received=True)
    assert not result['deal_results'] and result['processing_status'] == 'needs_clarification'
