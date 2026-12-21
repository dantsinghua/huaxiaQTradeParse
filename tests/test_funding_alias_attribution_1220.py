"""资金行情的机构归属开发回归。只核对方向、留痕和业务类型。"""
import json

import pytest

from huaxia.context_workflow import prepare_context
from huaxia.identity import normalize_identity_profile
from huaxia.workflow_wire import loads_workflow_object


def _message(profile, names, *, speaker='received', verb='借', broker=False):
    lines = []
    for number, name in enumerate(names, 1):
        parts = [name, verb, f'{number}D', f'{number}亿', f'{number}.25%']
        if broker:
            parts.insert(0, '【国利】')
        lines.append(' '.join(parts))
    return dict(message_id='msg', sender_id='speaker', source_account_id='account',
                conversation_id='session', message_direction=speaker, identity_profile=profile,
                message_time='2026-12-20T10:00:00+08:00', raw_text='\n'.join(lines))


def _directions(message):
    result = prepare_context(json.dumps(message, ensure_ascii=False))
    assert result['fast'] == 'yes'
    state = loads_workflow_object(result['state_json'], 'state')
    assert not state['inquiries'] and not state.get('deals')
    assert state['seen_message_ids'] == [message['message_id']]
    assert state['sources'][message['message_id']]['raw_text'] == message['raw_text']
    return [q['fields']['funding_direction'] for q in state['quotes']]


@pytest.mark.parametrize('speaker', ['sent', 'received'])
@pytest.mark.parametrize('verb', ['借', '出'])
def test_subject_overrides_transport(speaker, verb):
    profile = normalize_identity_profile(dict(org_aliases=['华夏', '中国', '中国理财', '华理'],
                                              enable_test_mask_aliases=False))
    opposite = '借' if verb == '出' else '出'
    for alias in profile['org_aliases']:
        assert _directions(_message(profile, [alias], speaker=speaker, verb=verb)) == [verb]
    for external in ('华夏银行', '中国银行', '华夏人寿', '华夏基金', '华夏久盈', '交银理财'):
        assert _directions(_message(profile, [external], speaker=speaker, verb=verb)) == [opposite]


@pytest.mark.parametrize('enabled', [True, False])
@pytest.mark.parametrize('broker', [True, False])
def test_mask_switch_and_explicit_alias(enabled, broker):
    profile = normalize_identity_profile(dict(enable_test_mask_aliases=enabled))
    for alias in ('中国理财', 'XX理财', '中国', '中国理', '【】'):
        expected = '借' if enabled else '出'
        assert _directions(_message(profile, [alias], broker=broker)) == [expected]
        registered = dict(profile, org_aliases=[*profile['org_aliases'], alias])
        assert _directions(_message(registered, [alias], broker=broker)) == ['借']
    assert _directions(_message(profile, ['华夏'], broker=broker)) == ['出']


def test_broker_self_reference_and_multiple_named_subjects():
    profile = normalize_identity_profile(dict(org_aliases=['中国'], enable_test_mask_aliases=False))
    for pronoun in ('我方', '本方'):
        assert _directions(_message(profile, [pronoun], broker=True)) == ['出']
    assert _directions(_message(profile, ['中国', '中国银行'], broker=True)) == ['借', '出']


@pytest.mark.parametrize('broker', [False, True])
def test_adjacent_verb_keeps_subject_boundary(broker):
    profile = normalize_identity_profile(dict(org_aliases=['华夏', '中国', '华理'],
                                              enable_test_mask_aliases=False))
    for name in profile['org_aliases']:
        message = _message(profile, [name], broker=broker)
        message['raw_text'] = message['raw_text'].replace(name + ' ', name)
        assert _directions(message) == ['借']


@pytest.mark.parametrize('name', ['中国', '中国银行', '我方', '本方'])
def test_named_question_is_not_a_publication(name):
    profile = normalize_identity_profile(dict(org_aliases=['中国'], enable_test_mask_aliases=False))
    message = _message(profile, [name])
    message['raw_text'] += '？'
    result = prepare_context(json.dumps(message, ensure_ascii=False))
    state = loads_workflow_object(result['state_json'], 'state')
    assert not state['quotes'] and not state.get('deals')


@pytest.mark.parametrize('verb', ['借', '出'])
@pytest.mark.parametrize('kind', ['brand', 'product', 'registered'])
def test_named_account_without_rate_keeps_its_inquiry(verb, kind):
    from huaxia.context_workflow import contextual_result

    profile = normalize_identity_profile(dict(enable_test_mask_aliases=False))
    prefix = {'brand': profile['canonical_name'], 'product': profile['own_product_prefixes'][0],
              'registered': '组合'}[kind]
    account = prefix + str(37) + '号'
    if kind == 'registered':
        profile['own_account_names'] = [account]
    message = _message(profile, [account], speaker='sent', verb=verb)
    message['raw_text'] = message['raw_text'].rsplit(maxsplit=1)[0]
    fields = dict(our_account_raw=account, funding_direction=verb, tenor='1D', amount_wan=10000)
    proposal = {'events': [dict(event_type='open', fields=fields)]}
    envelope = json.dumps(message, ensure_ascii=False)
    pre = prepare_context(envelope)
    pre_state = loads_workflow_object(pre['state_json'], 'state')
    assert not pre_state['quotes']
    result = contextual_result(json.dumps(proposal, ensure_ascii=False), envelope, '{}')
    state = loads_workflow_object(result['state_json'], 'state')
    assert not state['quotes'] and not state.get('deals')
    assert len(state['inquiries']) == 1
    inquiry = state['inquiries'][0]
    assert all(inquiry['fields'][key] == value for key, value in fields.items())
    assert inquiry['fields'].get('rate_pct') is None
    assert inquiry['field_sources']['our_account_raw']['message_ids'] == [message['message_id']]
