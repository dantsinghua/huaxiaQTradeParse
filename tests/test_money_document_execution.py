"""合成资金报文的逐单提交、重投和口语隔离检查。"""
import copy
import json

import pytest

from huaxia.context_workflow import prepare_context, contextual_result, prepare_money_model_prompt
from huaxia.repo_parser.money_rows import validate_money_workflow_rows
from huaxia.repo_parser.mq_format import build_repo_mq_messages
from huaxia.workflow_wire import loads_workflow_object


def _ticket(own, peer, term, amount, rate):
    return f'本方账户：{own}\n对手账户：{peer}\n方向：借\n金额：{amount}亿\n期限：{term}\n利率：{rate}%'


_A = _ticket('青松三号', '白鹭九号', '7D', 2, 1.78)
_B = _ticket('青松五号', '白鹭四号', '14D', 1, 1.88)
_C = _ticket('湖畔二号', '清泉八号', '21D', 4, 1.91)


def _turn(text, old=None, *, serial=1, side='sent', mode='confirmed_or_oral', **extra):
    m = dict(raw_text=text, message_id=f'm{serial}', source_account_id='my-company', conversation_id='receipt',
             message_time=f'2026-12-23T10:00:{serial:02d}+08:00', sender_id='owner' if side == 'sent' else 'peer',
             message_direction=side, counterparty_id='peer', deal_condition_rule=mode, **extra)
    pre = prepare_context(json.dumps(m), json.dumps(old or {}))
    result = pre
    if pre['fast'] == 'no':
        prompt = prepare_money_model_prompt(pre['message_json'], pre['state_json'], pre['history_json'],
                                            security_base_state_json=pre['security_base_state_json'])
        result = contextual_result('{"events":[]}', prompt['message_json'], pre['state_json'],
                                   security_base_state_json=pre['security_base_state_json'],
                                   model_refs_json=prompt['model_refs_json'])
    out = loads_workflow_object(result['result_json'], 'result')
    st = out['state'] = loads_workflow_object(result['state_json'], 'state')
    validate_money_workflow_rows(out)
    assert 'hxclause-' not in json.dumps(out)
    mq = build_repo_mq_messages(copy.deepcopy(out), message=m, session_id='test', workflow_authoritative=True)
    return st, out, pre, [row['route'] for row in mq]


@pytest.mark.parametrize('side', ['sent', 'received'])
@pytest.mark.parametrize('mode,count', [('confirmed_or_oral', 2), ('oral_required', 0), ('four_elements_and_account', 2)])
@pytest.mark.parametrize('separator', ['\n', '\r\n\r\n', '；'])
def test_adjacent_tickets_are_independent(side, mode, count, separator):
    text = _A + separator + _B
    st, out, pre, routes = _turn(text, side=side, mode=mode)
    assert pre['fast'] == 'yes' and st['version'] == 1 and st['seen_message_ids'] == ['m1']
    assert st['sources']['m1']['raw_text'] == text
    assert len(out['money_rows']) == len(st['inquiries']) == 2
    assert len(out['deal_results']) == len(st['deals']) == count
    assert len({r['deal_id'] for r in st['deals']}) == count
    assert routes == (['repo_deal'] if count else ['repo_inquiry']) * 2
    assert [s['boundary_source'] for s in out['message_analysis']['context_delta']['segments']] == ['document'] * 2
    for i, item in enumerate(st['inquiries']):
        f = item['fields']
        assert (f['tenor'], f['rate_pct'], f['amount_wan']) == [('7D', 1.78, 20000), ('14D', 1.88, 10000)][i]
        accounts = [('青松三号', '白鹭九号'), ('青松五号', '白鹭四号')][i]
        assert (f['our_account_raw'], f['counterparty_account_raw']) == (accounts if side == 'sent' else accounts[::-1])
        assert f['funding_direction'] == ('借' if side == 'sent' else '出')
    repeated, duplicate, _, sent = _turn(text, st, side=side, mode=mode)
    assert duplicate['processing_status'] == 'duplicate' and not sent and not duplicate['deal_results']
    assert repeated['deals'] == st['deals']


def test_existing_unrelated_order_is_not_rewritten():
    original = _turn(_C)[0]
    st, out, _, routes = _turn(_A + '\n' + _B, original, serial=2)
    assert st['inquiries'][0] == original['inquiries'][0]
    assert st['deals'][0] == original['deals'][0]
    assert len(st['deals']) == 3 and len(out['deal_results']) == 2 and routes == ['repo_deal'] * 2


def test_new_message_repeating_confirmed_orders_does_not_duplicate():
    text = _A + '\n' + _B
    original = _turn(text)[0]
    st, out, _, routes = _turn(text, original, serial=2)
    assert len(st['inquiries']) == 2 and st['deals'] == original['deals']
    assert not out['deal_results'] and not routes


def test_different_terms_cannot_rewrite_original_deal():
    original = _turn(_A)[0]
    different = _ticket('青松三号', '白鹭九号', '7D', 3, 1.88)
    st, out, _, _ = _turn(different + '\n' + _B, original, serial=2)
    assert st['deals'][0] == original['deals'][0]
    assert all(d['deal_id'] != original['deals'][0]['deal_id'] for d in out['deal_results'])


def test_reference_scope_conflict_keeps_both_tickets_read_only():
    original = _turn(_C)[0]
    st, _, _, routes = _turn(_A + '\n' + _B, original, serial=2, reply_to_message_id='m1',
                             reply_reference={'message_id': 'm1', 'conversation_id': 'wrong_scope'})
    assert st['deals'] == original['deals'] and not routes


def test_ordinary_offer_following_document_has_its_own_direction():
    st, out, _, routes = _turn(_A + '\n' + _B + '；另出隔夜3亿 1.62')
    assert len(out['deal_results']) == 2 and len(out['quote_results']) == 1
    assert routes.count('repo_quote') == 1 and routes.count('repo_deal') == 2
    f = st['quotes'][0]['fields']
    assert (f['funding_direction'], f['amount_wan'], f['rate_pct']) == ('出', 30000, 1.62)


@pytest.mark.parametrize('title', ['回购成交单', '【回购成交单】', '资金成交确认单：'])
def test_complete_tickets_may_have_a_standalone_title(title):
    text = '\n'.join([title, _A, title, _B])
    st, out, pre, routes = _turn(text)
    assert pre['fast'] == 'yes' and routes == ['repo_deal', 'repo_deal']
    assert len(st['inquiries']) == len(out['deal_results']) == 2
    assert st['sources']['m1']['raw_text'] == text
