"""只替换 Dify 网络边界，覆盖工作流输出、批次详情和下一轮上下文。"""
import json
import threading

import pytest

from huaxia import context_client
from huaxia.context_client import DifyContextClient, DifyRunError
from huaxia.tester_batch import BatchJob, MONEY_DOMAIN, MoneyWorkflowParser, ReceiverReplayParser
from huaxia.tester_replay import ReplayRegistry, ReplayScope


def _batch(monkeypatch, change):
    client = DifyContextClient('http://offline.invalid', api_key='offline')
    calls = []

    def request(route, payload):
        inputs = json.loads(payload)['inputs']
        msg = json.loads(inputs['message_json'])
        step = msg['step_no']
        calls.append((step, json.loads(inputs['state_json']), json.loads(inputs['history_json'])))
        result = dict(message_id=msg['message_id'], business_rows=[], money_rows=[], money_row_links=[])
        state = dict(conversation_id=msg['conversation_id'], source_account_id=msg['source_account_id'], step=step)
        data = dict(status='succeeded', id='run-' + step, workflow_id='workflow-' + step)
        outputs = {}
        if step == '2':
            change(result, state, outputs, data)
        data['outputs'] = dict({'result_json': json.dumps(result), 'state_json': json.dumps(state)}, **outputs)
        return {'data': data}

    monkeypatch.setattr(client, '_request', request)
    monkeypatch.setattr(context_client, 'DIFY_RETRY_BASE_SECONDS', 0)
    monkeypatch.setattr(context_client, 'DIFY_MAX_ATTEMPTS', 3)
    items = [
        dict(mid=str(i), session='one', sender='peer', our='own', peer='peer', direction='received',
             time='2026-12-22T12:00:00+08:00', text='synthetic', seq=i, sheet='single', row=i)
        for i in (1, 2, 3)
    ]
    job = BatchJob('plain', items, domain=MONEY_DOMAIN, halt_session_on_error=False, identity_profile={})
    job.start(lambda: MoneyWorkflowParser(client), threading.Semaphore())
    assert job.finished_event.wait(5) and job.phase == 'completed'
    return job, calls


@pytest.mark.parametrize('change, code, field', [
    (lambda r, s, o, d: s.clear(), 'MONEY_WORKFLOW_RESULT_INVALID', 'state_json'),
    (lambda r, s, o, d: s.pop('conversation_id'), 'MONEY_WORKFLOW_RESULT_INVALID', 'state.conversation_id'),
    (lambda r, s, o, d: s.update(conversation_id=None), 'MONEY_WORKFLOW_RESULT_INVALID', 'state.conversation_id'),
    (lambda r, s, o, d: s.update(conversation_id=''), 'MONEY_WORKFLOW_RESULT_INVALID', 'state.conversation_id'),
    (lambda r, s, o, d: r.clear(), 'MONEY_WORKFLOW_RESULT_INVALID', 'result_json'),
    (lambda r, s, o, d: r.pop('message_id'), 'MONEY_WORKFLOW_RESULT_INVALID', 'message_id'),
    (lambda r, s, o, d: r.update(message_id=None), 'MONEY_WORKFLOW_RESULT_INVALID', 'message_id'),
    (lambda r, s, o, d: r.update(message_id=''), 'MONEY_WORKFLOW_RESULT_INVALID', 'message_id'),
    (lambda r, s, o, d: r.update(message_id='untrusted'), 'WORKFLOW_IDENTITY_MISMATCH', ''),
    (lambda r, s, o, d: s.update(conversation_id='untrusted'), 'WORKFLOW_IDENTITY_MISMATCH', ''),
    (lambda r, s, o, d: s.update(source_account_id='untrusted'), 'WORKFLOW_IDENTITY_MISMATCH', ''),
    (lambda r, s, o, d: r.pop('money_rows'), 'MONEY_WORKFLOW_ROWS_INVALID', ''),
    (lambda r, s, o, d: r.update(money_row_links=[{}]), 'MONEY_ROW_LINKS_MISMATCH', ''),
    (lambda r, s, o, d: r.update(privacy_filtered=True, business_rows=[{}]), 'MONEY_WORKFLOW_ROWS_BLOCKED', ''),
    (lambda r, s, o, d: o.update(state_json=None), 'DIFY_OUTPUTS_JSON_MISSING', 'state_json'),
    (lambda r, s, o, d: o.update(state_json='null'), 'DIFY_OUTPUTS_OBJECT_REQUIRED', 'state_json'),
    (lambda r, s, o, d: o.update(result_json='[]'), 'DIFY_OUTPUTS_OBJECT_REQUIRED', 'result_json'),
    (lambda r, s, o, d: o.update(state_json=''), 'DIFY_OUTPUTS_JSON_INVALID', 'state_json'),
    (lambda r, s, o, d: o.update(result_json='{untrusted'), 'DIFY_OUTPUTS_JSON_INVALID', 'result_json'),
    (lambda r, s, o, d: s.update(_hx_archive_v1='!'), 'WORKFLOW_ARCHIVE_INVALID', 'state_json'),
    (lambda r, s, o, d: r.update(processing_status='security_blocked'), 'workflow_blocked', ''),
])
def test_bad_output_keeps_previous_success_and_each_run_id(monkeypatch, change, code, field):
    job, calls = _batch(monkeypatch, change)
    assert [step for step, _, _ in calls] == ['1', '2', '3']
    assert [job.detail(str(i))['row']['state'] for i in (1, 2, 3)] == ['done', 'failed', 'done']
    assert calls[2][1] == calls[1][1] and calls[2][1]['step'] == '1'
    assert [msg['step_no'] for msg in calls[2][2]] == ['1']
    failed = job.detail('2')
    assert failed['run_id'] == 'run-2' and failed['workflow_id'] == 'workflow-2'
    assert code.lower() in failed['error'].lower() and field in failed['error']
    assert 'untrusted' not in failed['error']
    snapshot = job.export_snapshot()
    assert snapshot.run_ids['2'] == 'run-2' and snapshot.workflow_ids['2'] == 'workflow-2'


def test_no_unsafe_identifiers_or_substitution_of_other_turn_workflow(monkeypatch):
    def reject(result, state, outputs, data):
        result.pop('message_id')
        data.update(id='sk-unsafe0000', workflow_id='untrusted\ntext')

    job, _ = _batch(monkeypatch, reject)
    failed = job.detail('2')
    assert failed['run_id'] == failed['workflow_id'] == ''
    assert 'sk-unsafe' not in failed['error'] and 'untrusted' not in failed['error']


def test_missing_run_id_does_not_hide_reported_workflow(monkeypatch):
    job, _ = _batch(monkeypatch, lambda r, s, o, d: d.pop('id'))
    failed = job.detail('2')
    assert failed['row']['state'] == 'failed' and failed['run_id'] == ''
    assert failed['workflow_id'] == 'workflow-2'


def test_blank_run_id_is_missing_even_when_workflow_id_exists(monkeypatch):
    client = DifyContextClient('http://offline.invalid', api_key='offline')
    monkeypatch.setattr(client, '_request', lambda route, payload: {
        'workflow_run_id': '   ', 'data': {'status': 'succeeded', 'workflow_id': 'workflow-x'},
    })
    with pytest.raises(DifyRunError, match='^DIFY_RUN_ID_MISSING$') as caught:
        client.parse({})
    assert caught.value.run_id is None and caught.value.workflow_id == 'workflow-x'


def test_outer_response_json_still_retries_and_inner_error_keeps_both_ids(monkeypatch):
    client = DifyContextClient('http://offline.invalid', api_key='offline')
    responses = iter([None, {'workflow_run_id': 'run-x', 'data': {
        'status': 'succeeded', 'workflow_id': 'workflow-x',
        'outputs': {'result_json': '{}', 'state_json': '{untrusted'},
    }}])

    def request(route, payload):
        response = next(responses)
        if response is None:
            raise json.JSONDecodeError('transport', '', 0)
        return response

    monkeypatch.setattr(client, '_request', request)
    monkeypatch.setattr(context_client, 'DIFY_RETRY_BASE_SECONDS', 0)
    monkeypatch.setattr(context_client, 'DIFY_MAX_ATTEMPTS', 3)
    with pytest.raises(DifyRunError, match='^DIFY_OUTPUTS_JSON_INVALID$') as caught:
        client.parse({})
    error = caught.value
    assert error.run_id == 'run-x' and error.workflow_id == 'workflow-x'
    assert [entry['transient'] for entry in error.attempts] == [True, False]
    assert error.attempts[-1]['workflow_run_id'] == 'run-x'


def test_legacy_client_can_still_omit_conversation_field():
    class Legacy:
        def parse(self, msg, *, state, history):
            return dict(message_id=msg['message_id'], state={}, deals_synced=True, targets_reconciled=True), {}

    rows, run_id = MoneyWorkflowParser(Legacy())(dict(
        message_id='single', conversation_id='one', message_time='2026-12-22T12:00:00+08:00', raw_text='synthetic',
    ))
    assert rows == [] and run_id == ''


@pytest.mark.parametrize('reason, expected', [
    ('DIFY_WORKFLOW_STATE_INCOMPLETE', 'DIFY_WORKFLOW_STATE_INCOMPLETE'),
    ('DIFY_OUTPUTS_JSON_INVALID', 'DIFY_OUTPUTS_JSON_INVALID'),
    ('untrusted raw error', 'workflow_failed'),
])
def test_replay_forwards_only_known_output_errors(reason, expected):
    class Engine:
        def parse_message(self, msg):
            error = DifyRunError(reason, run_id='run-x')
            error.workflow_id = 'workflow-x'
            error.output_field = 'untrusted raw field'
            raise error

    registry = ReplayRegistry(None, None)
    registry.scopes['one'] = ReplayScope(MONEY_DOMAIN, 1, {}, Engine())

    class Gateway:
        def call(self, method, path, payload, *, timeout):
            code, body = registry.handle(payload)
            assert code == 502 and body['error'] == 'REPLAY_FAILED'
            assert 'untrusted' not in json.dumps(body)
            return code, body

    parser = ReceiverReplayParser(Gateway(), MONEY_DOMAIN)
    parser.handle = 'one'
    parser.last_messages = {'s': 'last'}
    with pytest.raises(DifyRunError) as caught:
        parser(dict(message_id='m-1', session_id='s'))
    error = caught.value
    assert str(error) == expected and error.run_id == 'run-x' and error.workflow_id == 'workflow-x'


def test_replay_failure_never_returns_token_like_identifiers():
    class Engine:
        def parse_message(self, msg):
            error = DifyRunError('DIFY_OUTPUTS_JSON_INVALID', run_id='sk-unsafe0000')
            error.workflow_id = 'app-unsafe0000'
            error.output_field = 'state_json'
            raise error

    registry = ReplayRegistry(None, None)
    registry.scopes['one'] = ReplayScope(MONEY_DOMAIN, 1, {}, Engine())
    status, failure = registry.handle(dict(action='turn', handle='one', message=dict(session_id='s', message_id='m')))
    assert status == 502 and failure['output_field'] == 'state_json'
    assert failure['run_id'] == failure['workflow_id'] == ''
