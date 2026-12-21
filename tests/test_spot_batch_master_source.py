"""现券独立脚本的业务主数据来源。仅使用合成消息和内存客户端。"""
from copy import deepcopy
import json
import os
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from huaxia import es_sync_fuzzy
from scripts import export_spot_business_excel as export
from scripts import run_spot_bond_batch as batch


@pytest.fixture(autouse=True)
def isolated(monkeypatch):
    for k in tuple(os.environ):
        if k.startswith(('ES_', 'BUSINESS_ES_', 'MASTER_DATA_', 'SYNC_DATA_', 'DIFY_SPOT_BOND_', 'OWN_')):
            monkeypatch.delenv(k)


@pytest.mark.parametrize('config', [
    {}, {'BUSINESS_ES_MODE': 'raw'},
    {'BUSINESS_ES_MODE': 'raw', 'ES_BASE_URL': 'https://legacy.invalid', 'ES_SYNC_DIR': 'old'},
    {'BUSINESS_ES_MODE': 'remote'},
    {'BUSINESS_ES_MODE': 'remote', 'BUSINESS_ES_BASE_URL': 'https://isolated.invalid'},
])
def test_no_implicit_samples_and_no_cache_for_raw_or_incomplete_remote(monkeypatch, tmp_path, config):
    for k, v in config.items():
        monkeypatch.setenv(k, v)
    factory = Mock(side_effect=AssertionError('unexpected backend construction'))
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', factory)
    reader = export.make_fuzzy_service(tmp_path)
    assert reader.business_disabled
    assert reader.fuzzy_match({'text': '26星岭01', 'entity_types': ['bond']})['matches'] == []
    reader.close()
    assert not factory.called and not list(tmp_path.iterdir())


def test_explicit_configured_can_open_legacy_source(monkeypatch, tmp_path):
    monkeypatch.setenv('BUSINESS_ES_MODE', 'configured')
    svc = Mock()
    svc.status_snapshot.return_value = {'total_entities': 1}
    factory = Mock(return_value=svc)
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', factory)
    assert export.make_fuzzy_service(tmp_path) is svc
    assert factory.call_count == 1
    assert factory.call_args.kwargs['sync_dir'].name == 'es_sync_samples'
    assert not svc.sync_from_directory.called


def test_unknown_mode_is_not_a_request_for_local_fallback(monkeypatch, tmp_path):
    monkeypatch.setenv('BUSINESS_ES_MODE', 'misspelled')
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', Mock())
    with pytest.raises(ValueError, match='BUSINESS_ES_MODE_INVALID'):
        export.make_fuzzy_service(tmp_path)


@pytest.mark.parametrize('failure', [True, False])
def test_remote_miss_or_timeout_does_not_trigger_local_lookup(monkeypatch, tmp_path, failure):
    monkeypatch.setenv('BUSINESS_ES_BASE_URL', 'https://isolated.invalid')
    monkeypatch.setenv('BUSINESS_ES_INDEX', 'spot-synthetic')
    monkeypatch.setenv('BUSINESS_ES_TIMEOUT_SECONDS', '7')
    remote = Mock()
    remote.fuzzy_match_cached.return_value = {'matches': []}
    if failure:
        remote.fuzzy_match_cached.side_effect = TimeoutError
    factory = Mock(return_value=remote)
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', factory)
    reader = export.make_fuzzy_service(tmp_path)
    try:
        from huaxia.workflow_candidates import workflow_candidates

        payload = workflow_candidates(reader, 'spot_bond', {'raw_text': '26星岭01 1.88%', 'message_direction': 'received'}, [])
        assert bool((payload or {}).get('es_warnings')) is failure
        assert not (payload or {}).get('records')
        assert factory.call_count == 1 and not remote.sync_from_directory.called
        assert not factory.call_args.kwargs.get('sync_dir')
        assert factory.call_args.kwargs['es_index'] == 'spot-synthetic'
        assert factory.call_args.kwargs['es_timeout'] == 7
        assert [c.args[0]['entity_types'] for c in remote.fuzzy_match_cached.call_args_list] == [['bond']]
    finally:
        reader.close()
    remote.close.assert_called_once_with()


def test_closed_or_offline_report_cannot_call_current_master(monkeypatch):
    seen = []

    class Sheet:
        def __init__(self, *, fuzzy_service):
            self.fuzzy_service = fuzzy_service

        def add_message(self, msg, result, **kw):
            seen.append((self.fuzzy_service, kw['legacy_rows'], msg['raw_text']))

        def finalize(self):
            return {}

    monkeypatch.setattr(export, 'SpotBusinessSheetBuilder', Sheet)
    service = SimpleNamespace(business_disabled=False)
    records = [dict(message_id='m1', raw_text='已转录的报价', result={
        'business_rows': [], 'message_analysis': {'transcription': '附件信息'},
    })]
    before = deepcopy(records)
    export.rebuild_from_runs(records, fuzzy_service=service)
    assert records == before
    assert seen == [(None, [], '已转录的报价')]


def test_independent_dify_corpus_passes_typed_candidates_once_and_keeps_authority(monkeypatch):
    calls = []

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        def verify_app(self):
            return {}

        def parse(self, message, state, history, image_paths=None, master_data=None):
            calls.append((message, state, history, master_data))
            return {'business_rows': [], 'state': {}, 'message_id': message['message_id'],
                    'message_analysis': {'transcription': '只保留转录'}, 'deal_results': []}, {}

        def close(self):
            pass

    monkeypatch.setenv('DIFY_SPOT_BOND_BASE_URL', 'https://example.invalid')
    monkeypatch.setenv('DIFY_SPOT_BOND_API_KEY', 'test-only')
    monkeypatch.setattr(batch, 'SpotBondDifyClient', Client)
    reader = SimpleNamespace(fuzzy_match_cached=Mock(return_value={
        'matches': [dict(entity_type='bond', entity_id='sample-1', short_name='26星岭01', code='101993001.IB')]
    }))
    step, _ = export.make_batch_step('dify', fuzzy_service=reader)
    try:
        msg = dict(message_id='a', conversation_id='s', session_id='s', message_direction='sent',
                   raw_text='26星岭01 1.88%', identity_profile={'canonical_name': '合成理财'})
        result, _ = step(msg, '{}')
        assert len(calls) == 1 and calls[0][3]['records'][0]['bond_code'] == '101993001.IB'
        assert calls[0][0]['identity_profile'] == msg['identity_profile']
        assert result['business_rows'] == [] and result['deal_results'] == []
        assert reader.fuzzy_match_cached.call_count == 1
    finally:
        getattr(step, 'close', lambda: None)()


def test_checkpoint_distinguishes_business_source_and_explicit_identity(monkeypatch):
    def version():
        return batch._spot_options_digest(effective_mode='dify', resolved_url='isolated',
                                          resolved_wf_name=None, strict_wf=False, dify_app_info={},
                                          explicit_workflow_id=None, driver=None, dsl_sha256='fixed')[0]
    original = version()
    monkeypatch.setenv('BUSINESS_ES_MODE', 'remote')
    monkeypatch.setenv('BUSINESS_ES_BASE_URL', 'https://isolated.invalid')
    monkeypatch.setenv('BUSINESS_ES_INDEX', 'master-a')
    remote = version()
    monkeypatch.setenv('BUSINESS_ES_INDEX', 'master-b')
    other = version()
    monkeypatch.setenv('OWN_INST_ALIASES', '合成理财,合成甲')
    assert len({original, remote, other, version()}) == 4


@pytest.mark.parametrize('remote', [False, True])
def test_main_step_keeps_input_identity_and_never_reparses_transcription(monkeypatch, tmp_path, remote):
    class StopAfterStep(Exception):
        pass

    calls = []
    source = dict(message_id='m1', conversation_id='s1', session_id='s1',
                  message_time='2026-12-22T10:00:00+08:00', source_account_id='self',
                  message_direction='received', sender_id='them', raw_text='26星岭01 1.88%')
    monkeypatch.setenv('OWN_INST_ALIASES', '合成理财,合成甲')
    svc = Mock()
    svc.fuzzy_match_cached.return_value = {'matches': [{'entity_type': 'bond', 'entity_id': 'b',
                                                       'code': '101993001.IB', 'short_name': '26星岭01'}]}
    factory = Mock(return_value=svc)
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', factory)
    monkeypatch.setattr(batch, 'EsFuzzyService', Mock(side_effect=AssertionError('sample')))
    if remote:
        source['identity_profile'] = {'canonical_name': '指定机构'}
        monkeypatch.setenv('BUSINESS_ES_MODE', 'remote')
        monkeypatch.setenv('BUSINESS_ES_BASE_URL', 'https://isolated.invalid')
        monkeypatch.setenv('BUSINESS_ES_INDEX', 'spot-isolated')
    messages = tmp_path / 'input.jsonl'
    messages.write_text(json.dumps(source) + '\n', encoding='utf-8')

    class Client:
        def __init__(self, *args, **kwargs):
            pass

        def verify_app(self):
            return {'workflow_id': 'workflow'}

        def parse(self, message, state, history, image_paths=None, master_data=None):
            calls.append((message, state, history, master_data))
            return ({'message_id': 'm1', 'state': {'conversation_id': 's1'}, 'business_rows': [],
                     'message_analysis': {'transcription': '测试转录'}, 'deal_results': []},
                    {'workflow_id': 'workflow', 'workflow_run_id': 'run'})

        def close(self):
            pass

    def inspect_step(items, *, step_handler, **unused):
        assert len(items) == 1
        result, _ = step_handler(items[0], '{}')
        assert not result['business_rows'] and not result['deal_results']
        assert result['message_analysis']['transcription'] == '测试转录'
        raise StopAfterStep

    monkeypatch.setattr(batch, 'SpotBondDifyClient', Client)
    monkeypatch.setattr(batch, 'run_spot_bond_sessions', inspect_step)
    with pytest.raises(StopAfterStep):
        batch.run_batch(tmp_path / 'output', messages_file=messages, run_multi_quote_eval=False,
                        dify_base_url='https://isolated.invalid', dify_api_key='test-only')
    assert len(calls) == 1 and not (tmp_path / 'output' / '.batch_es_master_cache.json').exists()
    payload, state, history, master = calls[0]
    assert payload['raw_text'] == source['raw_text'] and not state and not history
    if remote:
        assert payload['identity_profile'] == source['identity_profile']
        assert master['records'][0]['bond_code'] == '101993001.IB'
        assert svc.fuzzy_match_cached.call_count == 1
        svc.close.assert_called_once_with()
    else:
        assert master is None and not factory.called
        assert '合成甲' in payload['identity_profile']['org_aliases']


def test_offline_export_does_not_open_remote_or_refresh_archived_identity(monkeypatch, tmp_path):
    monkeypatch.setenv('BUSINESS_ES_MODE', 'remote')
    monkeypatch.setenv('BUSINESS_ES_BASE_URL', 'https://isolated.invalid')
    monkeypatch.setenv('BUSINESS_ES_INDEX', 'spot-isolated')
    reader = Mock(side_effect=AssertionError('no online lookup during re-export'))
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', reader)
    assert export.make_fuzzy_service(tmp_path, offline=True) is None
    assert not reader.called


def test_export_command_keeps_existing_rows_offline_even_with_remote_env_file(monkeypatch, tmp_path):
    runs = tmp_path / 'old'
    runs.mkdir()
    original = json.dumps({
        'message_id': 'archived', 'session_id': 'session-a', 'message_direction': 'received',
        'raw_text': '合成消息',
        'result': {'business_rows': [], 'message_analysis': {'transcription': '已转录信息'}},
    })
    source = runs / 'runs.jsonl'
    source.write_text(original, encoding='utf-8')
    env = tmp_path / 'spot.env'
    env.write_text('BUSINESS_ES_MODE=remote\nBUSINESS_ES_BASE_URL=https://isolated.invalid\n'
                   'BUSINESS_ES_INDEX=spot-test\n', encoding='utf-8')
    for key in ('BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX'):
        monkeypatch.setenv(key, '')
        monkeypatch.delenv(key)
    reader = Mock(side_effect=AssertionError('offline source'))
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', reader)
    monkeypatch.setattr(export, 'make_batch_step', Mock(side_effect=AssertionError('no new parse')))
    target = tmp_path / 'offline.xlsx'
    assert export.main(['--runs-dir', str(runs), '--env-file', str(env), '--skip-batch-corpus',
                        '--messages', str(tmp_path / 'disabled.jsonl'), '--output', str(target)]) == 0
    assert os.environ['BUSINESS_ES_MODE'] == 'remote'
    assert not reader.called and target.stat().st_size
    assert source.read_text(encoding='utf-8') == original


def test_configured_sync_directory_wins_without_loading_existing_cache(monkeypatch, tmp_path):
    directory = tmp_path / 'selected'
    directory.mkdir()
    old = tmp_path / '.batch_es_master_cache.json'
    old.write_bytes(b'old')
    monkeypatch.setenv('BUSINESS_ES_MODE', 'configured')
    monkeypatch.setenv('ES_SYNC_DIR', str(directory))
    service = Mock()
    service.status_snapshot.return_value = {'total_entities': 0}
    factory = Mock(return_value=service)
    monkeypatch.setattr(es_sync_fuzzy, 'EsFuzzyService', factory)
    assert export.make_fuzzy_service(tmp_path) is service
    assert factory.call_args.kwargs['sync_dir'] == directory
    assert not factory.call_args.kwargs.get('storage_path')
    service.sync_from_directory.assert_called_once_with(replace_type=False, push_remote=False)
    assert old.read_bytes() == b'old'


def test_dsl_and_source_corpus_send_typed_candidates_before_projection(monkeypatch):
    from huaxia import spot_bond_workflow

    seen = []

    def pre(message_json, state_json, history_json, images_present, master_data_json):
        seen.append(json.loads(master_data_json))
        return {'state_json': '{}', 'result_json': '{"business_rows":[],"deal_results":[]}'}

    monkeypatch.setattr(spot_bond_workflow, 'prepare_spot_context', pre)
    monkeypatch.setattr(batch, '_compile_dify_pre_node', lambda _: (pre, 'isolated'))
    service = SimpleNamespace(fuzzy_match_cached=Mock(return_value={'matches': [{
        'entity_type': 'bond', 'entity_id': 'b', 'code': '101993001.IB', 'short_name': '26星岭01',
    }]}))
    for engine in ('source', 'dsl'):
        step, _ = export.make_batch_step(engine, fuzzy_service=service)
        result, _ = step({'raw_text': '26星岭01 1.88%', 'message_direction': 'received'}, '{}')
        assert not result['business_rows'] and not result['deal_results']
    assert len(seen) == service.fuzzy_match_cached.call_count == 2
    assert seen[0] == seen[1] and seen[0]['records'][0]['bond_code'] == '101993001.IB'
