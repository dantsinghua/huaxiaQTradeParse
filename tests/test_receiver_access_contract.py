"""独立凭据权限、采集入口、历史链接、会话标识的一致性。仅用内存对象。"""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from huaxia import integrations, msg_tester_web, terminal_messages
from huaxia.msg_receiver_service import SessionEngineHub, make_receiver_handler
from huaxia.parser_router import ParserMasterRouter


def test_source_permissions_are_independent_of_admin_permissions():
    registry = integrations.SourceAuthRegistry(source_keys={'s1': 'sample-source'})
    token = 'Bearer sample-source'
    assert registry.authenticate_http_request(token, allow_source_token=True) == (True, 's1')
    assert registry.authenticate_http_request(token, allow_source_token=False) == (False, None)
    assert registry.authenticate_http_request(None) == (False, None)
    registry = integrations.SourceAuthRegistry(source_keys={'s1': 'sample-source'}, global_api_key='sample-admin')
    assert registry.authenticate_http_request('Bearer sample-admin') == (True, None)
    assert registry.authenticate_http_request(token) == (False, None)
    assert integrations.SourceAuthRegistry().authenticate_http_request(None) == (True, None)


def test_collector_only_configuration_reserves_admin_routes():
    router = ParserMasterRouter(collector_api_keys={'sample': 'unit-collector'})
    hub = SimpleNamespace(source_auth=integrations.SourceAuthRegistry(), parser_router=router)
    handler = make_receiver_handler(hub)
    request = object.__new__(handler)
    request.headers = {}
    assert request._check_auth() is False
    assert request._check_download_auth({}) is False


@pytest.mark.parametrize('seconds,expected', [(0, True), (300, True), (301, False), (-301, False)])
def test_collector_uses_webhook_validity_window(monkeypatch, seconds, expected):
    monkeypatch.setattr(integrations.time, 'time', lambda: 1900000000)
    router = ParserMasterRouter(collector_post_secrets={'sample': 'test-only'})
    ts, sig = integrations.sign_webhook_payload('test-only', b'{}', 1900000000 + seconds)
    ok, _, _ = router.authenticate_collector_request(
        raw_body=b'{}', x_huaxia_timestamp=ts, x_huaxia_signature=sig, claimed_collector_id='sample')
    assert ok is expected


def test_async_collector_enqueues_once_without_webhook_reclassification():
    hub = object.__new__(SessionEngineHub)
    hub.upstream_webhook_secret = 'separate-test-channel'
    hub.parser_router = ParserMasterRouter(enable_content_classifier=False)
    hub.db_store = Mock()
    hub.db_store.precheck_or_enqueue_qidian_batch.return_value = {'to_dispatch': [1]}
    hub._bg_coordinator = Mock()
    hub.normalize_inbound_message = lambda msg: (msg['domain'], 'session1', {
        'message_id': 'm1', 'message_time': '2026-01-03T09:00:00+08:00'})
    hub.decide_parser_route = Mock(return_value=SimpleNamespace(
        target_parser='bond_parser', domain='spot_bond', to_dict=lambda: {'domain': 'spot_bond'}))
    hub.parser_router.record_dispatch = Mock()
    code, result = hub.receive_collector_messages(
        {'messages': [{'session_id': 'session1', 'message_id': 'm1', 'raw_text': 'test'}]},
        authed_collector_id='sample', ingest_mode='async')
    assert (code, result.get('queued_messages')) == (202, 1)
    assert hub.db_store.precheck_or_enqueue_qidian_batch.call_count == 1
    assert hub.parser_router.record_dispatch.call_count == 1
    assert hub.receive_webhook_messages({})[0] == 401


@pytest.mark.parametrize('path', ['/api/sessions/spot_bond/one', '/api/sessions/money_market/one/before/2/E1'])
def test_history_path_schema(path):
    assert msg_tester_web._session_history_path(path) == path.replace('/api/', '/v1/')


@pytest.mark.parametrize('path', ['/api/sessions/spot_bond/', '/api/sessions/other/one', '/api/sessions/spot_bond/one/before/0/E1'])
def test_invalid_history_arguments(path):
    assert msg_tester_web._session_history_path(path) is None


def test_manual_ids_keep_existing_escapes_and_hash_long_values():
    cap = terminal_messages.cap_session_id
    assert cap(' test~-one~~-B ') == 'test~-one~~-B'
    for raw in ('中' * 160, 'test/one#A', 'test?two%'):
        fixed = cap(raw)
        assert fixed == cap(fixed)
        assert len(fixed) <= 110
        assert not set(fixed).intersection('/#?%')
        assert fixed != cap(raw + '3')


def test_tester_browser_idle_timeout_not_tied_to_gateway_wait():
    assert msg_tester_web.TesterWebHTTPServer.request_timeout == 60
    assert msg_tester_web.ReceiverGatewayClient('http://127.0.0.1:1', timeout=900).timeout == 900


@pytest.mark.parametrize('step', ['1', 1])
def test_private_segment_context_keeps_only_allowed_input_fields(step):
    item = dict(our_trader_name='甲甲', counterparty_name='乙乙', source_sheet='sheet',
                raw_text='sample', message_time='2026-01-04T09:00:00+08:00')
    before = dict(item, message_id='prev', step_no=step, session_id='A', sender_name='乙乙',
                  message_direction='received', gold='unused', output='unused')
    request = dict(item, message_id='next', step_no=step, session_id='B',
                   sender_name='甲甲', message_direction='sent')
    context = terminal_messages.previous_private_by_id([before, request])
    assert list(context) == ['next'] and context['next'][0]['message_id'] == 'prev'
    assert not {'gold', 'output', 'session_id'}.intersection(context['next'][0])
    assert not terminal_messages.previous_private_by_id([before, dict(request, counterparty_name='丙丙')])
    assert not terminal_messages.previous_private_by_id([
        before, dict(request, message_time='2026-01-05T09:00:00+08:00')])
