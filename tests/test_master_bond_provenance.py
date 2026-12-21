"""主数据仅补未知券码。原文唯一明确时，之前的推测不得压过正文。"""
import json
from copy import deepcopy
import pytest

from huaxia.spot_bond_workflow import prepare_spot_context, finalize_spot_context
from huaxia.workflow_wire import loads_workflow_object

NAME = '26远航02'
MASTER = [{'entity_type': 'bond', 'bond_name': NAME, 'bond_code': '251812', 'market': 'SH'}]


def run(n, text, state=None, master=None, sent=False):
    msg = {'message_id': 'm'+str(n), 'conversation_id': 'test-inferred-bond', 'source_account_id': 'self',
           'sender_id': 'self' if sent else 'peer', 'message_direction': 'sent' if sent else 'received',
           'raw_text': text, 'message_time': f'2026-10-10T10:00:{n:02}+08:00'}
    p = prepare_spot_context(json.dumps(msg), json.dumps(state or {}), master_data_json=json.dumps(master or []))
    if p['fast'] == 'no':
        p = finalize_spot_context('{"events":[]}',p['message_json'],p['state_json'],p['master_data_json'],p['security_base_state_json'])
    return loads_workflow_object(p['state_json'],'state'), loads_workflow_object(p['result_json'],'result')


@pytest.mark.parametrize('quote', ['ofr 251813.SH 26远航02 2.13 1500', 'ofr 26远航02 (251813.SH) 2.13 1500'])
def test_unique_original_quote_supersedes_provisional_code(quote):
    original, _ = run(1, NAME + ' bid 2.12 2000', master=MASTER, sent=True)
    parent, = original['inquiries']
    assert parent['fields']['bond_code'] == '251812'
    saved = deepcopy(original)
    now, result = run(2, quote, original, MASTER)
    assert original == saved
    new, = now['inquiries']
    assert new['inquiry_id'] == parent['inquiry_id']
    assert new['fields']['bond_code'] == '251813'
    assert new['fields']['counter_yield_pct'] == 2.13
    assert new['fields']['counter_volume_wan'] == 1500
    assert new['fields']['yield_pct'] == 2.12
    assert new['inquiry_id'] in result['message_analysis']['target_inquiry_ids']
    assert 'CODE:251813' in now['bond_anchors']
    assert 'CODE:251812' not in now['bond_anchors']


@pytest.mark.parametrize('explicit,other', [
    ('251812.SH ', 'ofr 251813.SH 26远航02 2.13 1500'),
    ('', 'ofr 251813.SZ 26远航02 2.13 1500'),
    ('', 'ofr 251813.SH 26远航03 2.13 1500'),
    ('', 'ofr 251813.SH 26远航02 2.13 1500\nofr 251814.SH 26远航02 2.14 1500'),
])
def test_explicit_or_ambiguous_identity_does_not_replace_original(explicit, other):
    state, _ = run(1, explicit + NAME + ' bid 2.12 2000', master=MASTER, sent=True)
    old = state['inquiries'][0]
    final, _ = run(2, other, state, MASTER)
    selected = next(i for i in final['inquiries'] if i['inquiry_id'] == old['inquiry_id'])
    assert selected['fields']['bond_code'] == '251812'
    assert selected['fields'].get('counter_yield_pct') is None


def test_matching_original_quote_makes_code_authoritative():
    s1, _ = run(1, NAME + ' bid 2.12 2000', master=MASTER, sent=True)
    s2, _ = run(2, 'ofr 251812.SH 26远航02 2.13 1500', s1)
    s3, _ = run(3, 'ofr 251813.SH 26远航02 2.15 1600', s2)
    first = s3['inquiries'][0]['fields']
    assert first['bond_code'] == '251812' and first['counter_yield_pct'] == 2.13
