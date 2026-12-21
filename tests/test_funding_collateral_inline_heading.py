"""只用合成短表校验同一行的验券标题、身份和判词。"""
import json

import pytest

from huaxia.context_collateral import cc_candidate
from huaxia.context_workflow import prepare_context
from huaxia.workflow_wire import loads_workflow_object


def _turn(index, text, state=None, *, received=False):
    message = dict(raw_text=text, message_id=f'm{index}', source_account_id='a',
                   sender_id='b' if received else 'a', message_direction='received' if received else 'sent',
                   conversation_id='inline-bonds', conversation_type='private',
                   message_time=f'2026-12-22T09:0{index}:00+08:00', source_text_complete=True, content_type='text')
    reply = prepare_context(json.dumps(message), json.dumps(state or {}))
    assert reply['fast'] == 'yes'
    result = loads_workflow_object(reply['result_json'], 'result')
    result['state'] = loads_workflow_object(reply['state_json'], 'state')
    return result


@pytest.mark.parametrize('heading', ['请验券 ', '对券：', '麻烦核对券\t', '帮忙看一下券： '])
def test_request_first_bare_code_is_a_bond_not_an_amount(heading):
    text = heading + '102612341\n102612342'
    answer = _turn(1, text)
    doc, = answer['state']['collateral_records']
    assert doc['kind'] == 'COLLATERAL_REQUEST'
    assert doc['evidence_text'] == text
    assert [r['bond_code'] for r in doc['bond_items']] == ['102612341', '102612342']
    assert all(not r.get('bond_name_raw') and not r.get('market') and not r.get('face_amount_wan')
               and not r.get('eligibility') and r['evidence_text'] in text for r in doc['bond_items'])
    assert len(answer['money_rows']) == 2
    assert not answer['state']['inquiries'] and not answer['deal_results']


def test_name_verdict_cannot_be_assigned_to_prior_codes_by_position():
    previous = _turn(1, '请对券 102612341\n102612342')['state']
    result = _turn(2, '验券 26山岭MTN001 通过 86折\n26星澜MTN002 不通过', previous, received=True)
    old, new = result['state']['collateral_records']
    assert old == previous['collateral_records'][0]
    assert old['record_id'] != new['record_id']
    assert new['kind'] == 'COLLATERAL_RESULT' and len(result['money_rows']) == 2
    assert all(not b.get('bond_code') for b in new['bond_items'])
    first, second = new['bond_items']
    assert first['bond_name_raw'] == '26山岭MTN001' and first['eligibility'] == '通过'
    assert first['discount_ratio'] == pytest.approx(.86)
    assert second['bond_name_raw'] == '26星澜MTN002' and second['eligibility'] == '不通过'
    assert second.get('discount_ratio') is None


@pytest.mark.parametrize('with_prev', [False, True])
def test_each_reported_code_owns_its_verdict_and_discount(with_prev):
    prev = _turn(1, '对券 102612341\n102612342')['state'] if with_prev else {}
    report = '验券结果：102612342 不合格\n102612341 通过 88折'
    result = _turn(2, report, prev, received=True)
    doc, = result['state']['collateral_records']
    if with_prev:
        assert doc['record_id'] == prev['collateral_records'][0]['record_id']
    by_code = {r['bond_code']: r for r in doc['bond_items']}
    assert set(by_code) == {'102612341', '102612342'}
    assert by_code['102612341']['eligibility'] == '通过'
    assert by_code['102612341']['discount_ratio'] == pytest.approx(.88)
    assert by_code['102612342']['eligibility'] == '不通过'
    assert by_code['102612342'].get('discount_ratio') is None
    assert len(result['money_rows']) == 2 and not result['deal_results']


@pytest.mark.parametrize('body', [
    '验券 20261229\n20261230', '验券 2026/12/29 12:00', '验券 13812345678',
    '今天验券 102612341 通过吗？', '如果验券 102612341 通过 88折', '验券 102612341 通过了再说',
    '央行公告 验券 102612341 通过 88折', '日评：对券 102612341 报价1.85%',
    '这两笔都是 660000 770000', '借7D 3000万，利率1.85%', '请验券 120000万', '验券 12345',
    '验券结果 102612341', '请问验券 102612341 要多久', '聊天里提到验券 123456 654321',
])
def test_numbers_headings_and_market_news_cannot_create_a_new_collateral_fact(body):
    candidate = cc_candidate({'raw_text': body})
    assert not any(item.get('bond_items') and item.get('request_kind', 'request') == 'request'
                   for item in (candidate or {}).get('items', []))


def _known_request():
    state = _turn(1, '请验券 102612341\n102612342')['state']
    state['resolved_entities'] = {'bonds': {
        key: dict(entity_type='bond', entity_id=key, code=key, short_name=name,
                  role_code='collateral_bond', match_status='matched')
        for key, name in [('102612341.IB', '26山岭MTN001'), ('102612342.IB', '26星澜MTN002')]
    }}
    return state


@pytest.mark.parametrize('prefix', ['验券 ', ''])
def test_verified_name_reply_reuses_code_only_request_even_out_of_order(prefix):
    previous = _known_request()
    result = _turn(2, prefix + '26星澜MTN002 不通过', previous, received=True)
    record, = result['state']['collateral_records']
    assert record['record_id'] == previous['collateral_records'][0]['record_id']
    first, second = record['bond_items']
    assert not first.get('eligibility')
    assert second['bond_code'] == '102612342' and second['eligibility'] == '不通过'
    assert second['bond_name_raw'] == '26星澜MTN002'
    conflict = _turn(3, '都通过', result['state'], received=True)
    assert conflict['state']['collateral_records'] == result['state']['collateral_records']
    assert not any(r.get('eligible') for r in conflict['money_rows'])


def test_unresolved_bare_code_cannot_be_blanket_approved():
    state = _turn(1, '请验券 102612341')['state']
    result = _turn(2, '都通过', state, received=True)
    assert result['state']['collateral_records'] == state['collateral_records']
    assert not any(r.get('eligible') for r in result['money_rows'])
    assert any(v.get('code') == 'COLLATERAL_REPLY_TARGET_UNRESOLVED' for v in result['issues'])


@pytest.mark.parametrize('bad', ['conflicting', 'ambiguous', 'wrong_type', 'requires_review'])
def test_uncertain_master_data_never_links_name_to_a_bare_code(bad):
    state = _known_request()
    known = state['resolved_entities']['bonds']
    hit = known['102612342.IB']
    if bad == 'conflicting':
        known['102612341.IB']['short_name'] = hit['short_name']
    elif bad == 'ambiguous':
        hit['match_status'] = 'ambiguous'
    elif bad == 'wrong_type':
        hit['entity_type'] = 'plan'
    else:
        hit['review_required'] = True
    result = _turn(2, '验券 26星澜MTN002 不通过', state, received=True)
    assert result['state']['collateral_records'][0] == state['collateral_records'][0]
