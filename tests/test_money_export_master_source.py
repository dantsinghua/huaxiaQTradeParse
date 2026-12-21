"""资金离线重建只能使用已留存的匹配和明确选择的本地来源。"""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from huaxia.repo_parser import pipeline
from huaxia.tester_batch import _MoneyLookup
from scripts import export_money_kafka_excel as export


@pytest.fixture
def service(monkeypatch):
    for name in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'ES_BASE_URL',
                 'ES_SYNC_DIR', 'SYNC_DATA_DIR', 'MASTER_DATA_SOURCE_MODE'):
        monkeypatch.delenv(name, raising=False)
    log = []

    def factory():
        log.append('open')
        return SimpleNamespace(close=lambda: log.append('close'))

    monkeypatch.setattr(pipeline, '_default_fuzzy_service', factory)
    return log


@pytest.mark.parametrize('settings', [
    {}, {'BUSINESS_ES_MODE': 'raw'}, {'BUSINESS_ES_MODE': 'configured'},
    {'BUSINESS_ES_MODE': 'remote', 'BUSINESS_ES_BASE_URL': 'https://example.invalid'},
    {'MASTER_DATA_SOURCE_MODE': 'db_direct'},
    {'BUSINESS_ES_MODE': 'configured', 'ES_BASE_URL': 'https://example.invalid', 'ES_SYNC_DIR': 'unused'},
    {'BUSINESS_ES_MODE': 'raw', 'ES_SYNC_DIR': 'unused'},
])
def test_rebuild_never_borrows_a_sample_or_a_remote_source(settings, service, monkeypatch):
    for k, v in settings.items():
        monkeypatch.setenv(k, v)
    report = export.collect_records([], mq_source='rebuild')
    assert service == []
    assert 'es_sync_samples' not in report['mq_source_note']


def test_explicit_file_service_is_released_and_disabled_when_not_requested(tmp_path, service, monkeypatch):
    monkeypatch.setenv('BUSINESS_ES_MODE', 'configured')
    monkeypatch.setenv('ES_SYNC_DIR', str(tmp_path))
    export.collect_records([], mq_source='rebuild', fuzzy='none')
    assert not service
    export.collect_records([], mq_source='rebuild')
    assert service == ['open', 'close']


def test_offline_lookup_closes_when_reconstruction_fails(tmp_path, service, monkeypatch):
    monkeypatch.setenv('BUSINESS_ES_MODE', 'configured')
    monkeypatch.setenv('ES_SYNC_DIR', str(tmp_path))
    with pytest.raises(TypeError):
        export.collect_records([{'turn_index': object()}], mq_source='rebuild')
    assert service == ['open', 'close']


@pytest.mark.parametrize('lookup', [{}, {'102600011.IB': {'entity_type': 'bond', 'code': '102600011.IB',
                                                           'entity_id': 'test-id', 'primary_key': 'test-primary',
                                                           'short_name': '26山岭MTN001'}}])
def test_bond_binding_and_explicit_miss_survive_archiving(lookup, monkeypatch):
    result = {'collateral_results': [{'record_id': 'c1'}], 'es_entity_recognitions': {'driver': 'raw'}}
    resolved = {'bond_lookup': deepcopy(lookup)}
    export.retain_batch_bond_lookup(result, resolved)
    resolved['bond_lookup'].clear()
    assert result['es_entity_recognitions']['bond_lookup'] == lookup
    seen = []

    def capture(_, **kwargs):
        seen.append((kwargs['fuzzy_service'], kwargs['es_resolved']['bond_lookup']))
        return []

    monkeypatch.setattr(export, 'build_repo_mq_messages', capture)
    export._rebuild_turn_messages({'message': {}, 'result': result}, {'inqs': {}, 'deals': {}, 'state': {}}, object())
    assert seen == [(None, lookup)]


def test_archive_with_explicit_raw_mode_never_reopens_a_local_lookup(monkeypatch):
    calls = []
    monkeypatch.setattr(export, 'build_repo_mq_messages', lambda _, **kw: calls.append(kw['fuzzy_service']) or [])
    for archived in ({'driver': 'raw'}, {'driver': 'workflow-snapshot', 'slots': {}}):
        turn = {'message': {}, 'result': {'es_entity_recognitions': archived}}
        export._rebuild_turn_messages(turn, {'inqs': {}, 'deals': {}, 'state': {}}, object())
    assert calls == [None, None]


@pytest.mark.parametrize('matched', [True, False])
def test_rebuilt_collateral_report_preserves_binding_without_stored_payloads(matched, service):
    message = {
        'message_id': 'm1', 'source_account_id': 'self', 'sender_id': 'peer',
        'conversation_id': 'export-example', 'message_direction': 'received',
        'conversation_type': 'private', 'message_time': '2026-12-20T10:15:00+08:00',
        'raw_text': '请验券\n102600011.IB 26山岭MTN001 3000万',
        'source_text_complete': True, 'content_type': 'text',
    }
    bond = {'bond_code': '102600011', 'market': 'IB', 'bond_name_raw': '26山岭MTN001',
            'face_amount_wan': 3000}
    result = {'processing_status': 'ok', 'state': {}, 'collateral_results': [{
        'record_id': 'c1', 'kind': 'COLLATERAL_REQUEST', 'request_kind': 'request',
        'source_message_id': 'm1', 'bond_items': [bond],
    }]}
    lookup = {'102600011.IB': {'entity_type': 'bond', 'code': '102600011.IB',
                               'entity_id': 'e-id', 'primary_key': 'bond-test-1',
                               'short_name': '26山岭MTN001'}} if matched else {}
    export.retain_batch_bond_lookup(result, {'bond_lookup': lookup})
    assert export.attach_runtime_repo_mq(result, message, None) == 1
    saved, = result.pop('repo_mq_messages')
    result.pop('state')
    turn = dict(result=result, message=message, execution='succeeded', turn_index=1, suite='collateral_context')
    rebuilt = export.collect_records([turn], mq_source='rebuild')
    assert not rebuilt['errors'] and not service
    row, = (r for r in rebuilt['records'] if r['sheet_key'] == 'match')
    assert row['payload']['data'] == saved['data']
    assert row['payload']['data']['bonds'][0]['bondId'] == ('bond-test-1' if matched else '')


def test_lookup_failure_can_only_be_injected_with_a_valid_type():
    calls = []

    def timeout(method, path, payload):
        calls.append(payload['entity_types'])
        raise TimeoutError

    lookup = _MoneyLookup(SimpleNamespace(call=timeout))
    try:
        for query in ({'text': '合成'}, {'text': '合成', 'entity_types': ['bond', 'plan']}):
            assert lookup.fuzzy_match(query) == {'matches': []}
        assert not calls and not lookup.unavailable
        assert lookup.fuzzy_match({'text': '合成', 'entity_types': ['bond']}) == {'matches': []}
        assert calls == [['bond']] and lookup.unavailable and lookup.match_warning
    finally:
        lookup.close()
