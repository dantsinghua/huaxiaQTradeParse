"""6b844a4 深度审查（接收器 / Kafka / 测试台 / ES）回归：P0-5、P0-8、P1-12、P1-16~19、P2-1、P2-2。"""
from __future__ import annotations

import contextlib
import hashlib
import hmac
import http.client
import json
import logging
import os
import struct
import threading
import time
from types import SimpleNamespace
from unittest import mock

import pytest

from huaxia import kafka_wire, msg_tester_web as web
from huaxia.es_sync_fuzzy import BusinessEsReader, EsFuzzyService, valid_es_index_name
from huaxia.integrations import SourceAuthRegistry, sign_webhook_payload
from huaxia.kafka_wire import KafkaWireError, PureKafkaProducer, _KafkaTcpConn, _ProduceOutcomeUnknown
from huaxia.msg_receiver_service import (
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
    restore_message_analysis_side,
)
from huaxia.parser_router import ParserMasterRouter
from huaxia.tester_batch import BatchService
from huaxia.workflow_wire import workflow_side_json

_AUTH_ENV = ('MSG_RECEIVER_API_KEY', 'MSG_RECEIVER_POST_SECRET', 'UPSTREAM_WEBHOOK_SECRET', 'REVIEW_CALLBACK_SECRET',
             'COLLECTOR_API_KEYS_JSON', 'COLLECTOR_POST_SECRETS_JSON', 'QIDIAN_SOURCE_KEYS_JSON',
             'QIDIAN_SOURCE_ID', 'QIDIAN_API_KEY', 'REPO_DEAL_CONDITION_RULE',
             'BUSINESS_ES_MODE', 'BUSINESS_ES_BASE_URL', 'BUSINESS_ES_INDEX', 'MASTER_DATA_SOURCE_MODE')


@pytest.fixture
def clean_env(monkeypatch):
    for key in _AUTH_ENV:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv('MSG_RECEIVER_PUBLIC_ONLY', '0')
    return monkeypatch


def _sandbox_hub(**overrides):
    kwargs = dict(tester_sandbox=True, tester_settings_snapshot={'BUSINESS_ES_MODE': 'raw'}, engine_mode='dsl',
                  llm_enabled=False, es_service=EsFuzzyService(use_env_credentials=False),
                  kafka_bootstrap_servers='', start_background_workers=False)
    kwargs.update(overrides)
    return SessionEngineHub(**kwargs)


def _money(hub, mid, text, role='received', sid='rv-6b8'):
    return hub.parse_message(dict(domain='money_market', session_id=sid, message_id=mid,
                                  message_time='2026-12-21T09:10:00+08:00', role=role, raw_text=text,
                                  our_party='我方', counterparty='对方'))


# ---------------------------------------------------------------- P0-5


def test_p0_5_oral_required_snapshot_rule_reaches_mq_builder(clean_env):
    hub = _sandbox_hub(tester_settings_snapshot={'REPO_DEAL_CONDITION_RULE': 'oral_required', 'BUSINESS_ES_MODE': 'raw'})
    try:
        turn = _money(hub, 'm1', '华夏合盈46号出7D 5000万 1.85%')
        er = turn['engine_result']
        assert er.get('deal_results') in (None, [])
        events = [(m.get('eventType'), (m.get('data') or {}).get('dealId')) for m in er.get('repo_mq_messages') or []]
        assert not any(ev == 'deal.created' or deal_id for ev, deal_id in events), events
        assert hub._money_deal_rule({}) == 'oral_required'
        assert hub._money_deal_rule({'deal_condition_rule': 'confirmed_or_oral'}) == 'confirmed_or_oral'
    finally:
        hub.close()


def test_p0_5_all_repo_deal_entry_points_receive_rule():
    import inspect
    from huaxia import msg_receiver_service as svc

    src = inspect.getsource(svc.SessionEngineHub._parse_turn) + inspect.getsource(svc.SessionEngineHub._run_money_engine)
    for call in ('enrich_repo_result_with_fuzzy_entities(', 'enrich_authoritative_ocr_result(',
                 'build_repo_mq_messages(', 'sync_repo_deals('):
        chunk = src.split(call, 1)[1].split(')\n', 1)[0]
        assert 'deal_condition_rule=self._money_deal_rule(' in chunk, call


# ---------------------------------------------------------------- P0-8


class _StubHub(SimpleNamespace):
    pass


def _stub_hub(**kw):
    hub = _StubHub(
        source_auth=kw.pop('source_auth', SourceAuthRegistry()),
        parser_router=kw.pop('parser_router', ParserMasterRouter()),
        upstream_webhook_secret=kw.pop('upstream_webhook_secret', None),
        logger=logging.getLogger('test.review6b8'),
        db_store=None,
        workflows_snapshot=lambda: {},
        _hold_existing_session_ref=lambda *_a, **_k: contextlib.nullcontext(None),
    )
    for k, v in kw.items():
        setattr(hub, k, v)
    return hub


@contextlib.contextmanager
def _serve(hub, api_token=None, live=None):
    server = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token=api_token, live=live))
    th = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
    th.start()
    try:
        yield server.server_address[1]
    finally:
        server.shutdown()
        server.server_close()
        th.join(timeout=3)


def _call(port, method, path, body=None, headers=None):
    conn = http.client.HTTPConnection('127.0.0.1', port, timeout=10)
    try:
        raw = body if isinstance(body, bytes) else (json.dumps(body).encode() if body is not None else None)
        hdrs = {'Content-Type': 'application/json'}
        hdrs.update(headers or {})
        conn.request(method, path, body=raw, headers=hdrs)
        resp = conn.getresponse()
        resp.read()
        return resp.status
    finally:
        conn.close()


_META = {'post_type': 'meta_event'}


def test_p0_8_local_dev_mode_without_any_credential_stays_open(clean_env):
    with _serve(_stub_hub()) as port:
        assert _call(port, 'POST', '/v1/messages', _META) == 200


@pytest.mark.parametrize('variant', ['qidian_source_keys', 'source_auth_global', 'upstream_webhook',
                                     'review_callback', 'qtrade_live', 'post_secret'])
def test_p0_8_any_production_credential_fails_closed(clean_env, variant):
    live = None
    kw = {}
    if variant == 'qidian_source_keys':
        kw['source_auth'] = SourceAuthRegistry(source_keys={'seat-1': 'seat-token'})
    elif variant == 'source_auth_global':
        kw['source_auth'] = SourceAuthRegistry(global_api_key='admin-only-key')
    elif variant == 'upstream_webhook':
        kw['upstream_webhook_secret'] = 'wh-secret'
    elif variant == 'review_callback':
        clean_env.setenv('REVIEW_CALLBACK_SECRET', 'cb-secret')
    elif variant == 'post_secret':
        clean_env.setenv('MSG_RECEIVER_POST_SECRET', 'post-secret')
    else:
        live = SimpleNamespace(secrets={'review': 'qt-secret'}, collectors=frozenset(),
                               qtrade_source=lambda *_a: '', belongs=lambda *_a: False)
    with _serve(_stub_hub(**kw), live=live) as port:
        assert _call(port, 'POST', '/v1/messages', _META) == 401
        assert _call(port, 'POST', '/v1/messages', _META, {'Authorization': 'Bearer wrong'}) == 401
        assert _call(port, 'POST', '/v1/files', b'x', {'Content-Type': 'application/octet-stream'}) == 401
        assert _call(port, 'POST', '/v1/collectors/messages', {'messages': []}) == 401
        assert _call(port, 'GET', '/v1/workflows/config') == 401


def test_p0_8_correct_credentials_still_pass(clean_env):
    # 企点席位密钥只用于企点批次；全局管理密钥可用于公网接口
    reg = SourceAuthRegistry(source_keys={'seat-1': 'seat-token'}, global_api_key='admin-only-key')
    hub = _stub_hub(source_auth=reg, receive_qidian_batch=lambda *_a, **_k: (200, {'accepted': True}))
    with _serve(hub) as port:
        assert _call(port, 'POST', '/v1/messages', _META, {'Authorization': 'Bearer admin-only-key'}) == 200
        assert _call(port, 'POST', '/v1/messages', _META, {'Authorization': 'Bearer seat-token'}) == 401
        assert _call(port, 'POST', '/v1/qidian/batches', {}, {'Authorization': 'Bearer seat-token'}) != 401
    # 采集端专属密钥
    router = ParserMasterRouter(collector_api_keys={'c1': 'collector-key'})
    with _serve(_stub_hub(parser_router=router)) as port:
        assert _call(port, 'POST', '/v1/messages', _META, {'Authorization': 'Bearer collector-key'}) == 200
        assert _call(port, 'POST', '/v1/messages', _META) == 401
    # 复核回调签名仍能鉴权（仅配 REVIEW_CALLBACK_SECRET）
    clean_env.setenv('REVIEW_CALLBACK_SECRET', 'cb-secret')
    body = json.dumps({'session_id': 's', 'message_id': 'm', 'flags': []}).encode()
    ts, sig = sign_webhook_payload('cb-secret', body)
    with _serve(_stub_hub()) as port:
        assert _call(port, 'POST', '/v1/internal/review-flags', body,
                     {'X-Huaxia-Timestamp': ts, 'X-Huaxia-Signature': sig}) == 404
        assert _call(port, 'POST', '/v1/internal/review-flags', body) == 401


def test_p0_8_router_require_auth_flag():
    router = ParserMasterRouter()
    assert router.authenticate_collector_request(raw_body=b'{}')[0] is True
    assert router.authenticate_collector_request(raw_body=b'{}', require_auth=True) == (False, None, 'UNAUTHORIZED')


# ---------------------------------------------------------------- P1-12


def test_p1_12_sandbox_without_snapshot_never_falls_back_to_sample_index(clean_env):
    hub = SessionEngineHub(tester_sandbox=True, engine_mode='dsl', llm_enabled=False,
                           kafka_bootstrap_servers='', start_background_workers=False)
    try:
        assert isinstance(hub.business_es_service, BusinessEsReader)
        assert hub.business_es_service.business_disabled
        assert hub.business_es_service is not hub.es_service
    finally:
        hub.close()
    clean_env.setenv('BUSINESS_ES_MODE', 'raw')
    hub = _sandbox_hub(tester_settings_snapshot=None)
    try:
        assert isinstance(hub.business_es_service, BusinessEsReader)
    finally:
        hub.close()


def test_p1_12_explicit_service_without_env_is_kept(clean_env):
    svc = EsFuzzyService(use_env_credentials=False)
    hub = _sandbox_hub(tester_settings_snapshot=None, es_service=svc)
    try:
        assert hub.business_es_service is svc
    finally:
        hub.close()


def test_p1_12_admin_switch_to_db_direct_refreshes_business_source(clean_env):
    hub = _sandbox_hub(tester_settings_snapshot={})
    try:
        child = hub.new_replay_engine() if hasattr(hub, 'new_replay_engine') else None
        assert isinstance(hub.business_es_service, BusinessEsReader)
        with _serve(hub) as port:
            assert _call(port, 'POST', '/v1/entities/es-config', {'source_mode': 'db_direct'}) == 200
        assert hub.es_service.source_mode == 'db_direct'
        assert hub.business_es_service is hub.es_service
        if child is not None:
            assert child.business_es_service is hub.business_es_service
        hub.es_service.update_config(source_mode='file_schedule')
        hub.refresh_business_es()
        assert isinstance(hub.business_es_service, BusinessEsReader)
        if child is not None:
            child.close()
    finally:
        hub.close()


# ---------------------------------------------------------------- P1-16


def _produce_v0_response(topic, part=0, err=0, offset=7):
    t = topic.encode()
    return (struct.pack('>i', 1) + struct.pack('>h', len(t)) + t + struct.pack('>i', 1)
            + struct.pack('>ihq', part, err, offset))


def _failover_producer(monkeypatch, fail_a):
    monkeypatch.setattr(kafka_wire.time, 'sleep', lambda *_: None)
    producer = PureKafkaProducer('a:1')
    conn_a, conn_b = _KafkaTcpConn('a', 1), _KafkaTcpConn('b', 2)
    plan = SimpleNamespace(produce_version=0)
    fail_a(conn_a, monkeypatch, plan)
    monkeypatch.setattr(conn_b, 'get_plan', lambda **_: plan)
    sent_b = []

    def rpc_b(api_key, ver, body):
        sent_b.append(api_key)
        return _produce_v0_response('t.topic')

    monkeypatch.setattr(conn_b, 'rpc', rpc_b)
    routes = iter([{0: ('a', 1)}, {0: ('b', 2)}, {0: ('b', 2)}])
    monkeypatch.setattr(producer, '_routes_for_topic', lambda *_: next(routes))
    monkeypatch.setattr(producer, '_connection', lambda addr: conn_a if addr == ('a', 1) else conn_b)
    return producer, sent_b


def test_p1_16_connect_timeout_before_produce_fails_over(monkeypatch):
    def fail(conn, mp, plan):
        mp.setattr(conn, 'get_plan', lambda **_: plan)

        def boom():
            raise TimeoutError('connect timed out')
        mp.setattr(conn, '_ensure_sock_unlocked', boom)

    producer, sent_b = _failover_producer(monkeypatch, fail)
    out = producer.send_immutable('t.topic', 'k', b'{}', send_time_ms=1)
    assert out['offset'] == 7 and sent_b == [0]


def test_p1_16_api_versions_timeout_fails_over(monkeypatch):
    def fail(conn, mp, plan):
        def boom(**_):
            raise TimeoutError('api versions timed out')
        mp.setattr(conn, 'get_plan', boom)

    producer, sent_b = _failover_producer(monkeypatch, fail)
    assert producer.send_immutable('t.topic', 'k', b'{}', send_time_ms=1)['offset'] == 7
    assert sent_b == [0]


def test_p1_16_timeout_after_produce_sent_aborts_without_resend(monkeypatch):
    sock = mock.Mock()
    sock.recv.side_effect = TimeoutError()

    def fail(conn, mp, plan):
        mp.setattr(conn, 'get_plan', lambda **_: plan)
        mp.setattr(conn, '_ensure_sock_unlocked', lambda: sock)

    producer, sent_b = _failover_producer(monkeypatch, fail)
    with pytest.raises(_ProduceOutcomeUnknown):
        producer.send_immutable('t.topic', 'k', b'{}', send_time_ms=1)
    assert sock.sendall.call_count == 1 and sent_b == []


class _FrameSock:
    def __init__(self, corr_delta):
        self.corr_delta = corr_delta
        self.buf = b''
        self.closed = False

    def sendall(self, frame):
        corr = struct.unpack_from('>i', frame, 8)[0]
        body = struct.pack('>i', corr + self.corr_delta) + b'\x00\x00'
        self.buf = struct.pack('>i', len(body)) + body

    def recv(self, n):
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def close(self):
        self.closed = True


@pytest.mark.parametrize('api_key,expected', [(18, KafkaWireError), (0, _ProduceOutcomeUnknown)])
def test_p1_16_wire_error_closes_poisoned_socket(monkeypatch, api_key, expected):
    conn = _KafkaTcpConn('a', 1)
    sock = _FrameSock(corr_delta=5)
    conn._sock = sock
    with pytest.raises(expected):
        conn.rpc(api_key, 0, b'')
    assert sock.closed and conn._sock is None


# ---------------------------------------------------------------- P1-17


def _authoritative_ocr_hub(monkeypatch, mutate):
    hub = _sandbox_hub()
    orig = hub._run_money_engine

    def run(message, prev_state, history, **kw):
        out, tag = orig(message, prev_state, history, **kw)
        out.setdefault('message_analysis', {})['ocr_text_normalized'] = message['raw_text'] + ' 图中补充'
        mutate(out)
        hub._tls.last_parser_meta = {'service': 'repo_parser', 'authoritative': True,
                                     'parser_trace': {'driver': 'dify'}, 'review_flags': list(out.get('review_flags') or []),
                                     'review_status': ''}
        return out, 'dify-http:run-1'

    monkeypatch.setattr(hub, '_run_money_engine', run)
    return hub


def test_p1_17_missing_business_rows_does_not_crash(clean_env, monkeypatch):
    hub = _authoritative_ocr_hub(monkeypatch, lambda out: out.pop('business_rows', None))
    try:
        turn = _money(hub, 'o1', '华夏合盈46号出7D 5000万 1.85%')
        assert turn['turn_no'] == 1
    finally:
        hub.close()


def test_p1_17_blocked_message_skips_post_ocr_es_and_keeps_flags(clean_env, monkeypatch):
    keep = {'source': 'workflow', 'code': 'NEEDS_CLARIFICATION', 'reason': '待澄清'}

    def block(out):
        out['message_analysis']['target_warning'] = 'AMBIGUOUS'
        out['review_flags'] = [keep]

    hub = _authoritative_ocr_hub(monkeypatch, block)
    from huaxia import msg_receiver_service as svc

    calls = []
    real = svc.enrich_authoritative_ocr_result
    monkeypatch.setattr(svc, 'enrich_authoritative_ocr_result',
                        lambda *a, **k: calls.append(k.get('message')) or real(*a, **k))
    try:
        turn = _money(hub, 'o2', '华夏合盈46号出7D 5000万 1.85%')
        assert calls == []
        assert keep in (turn['engine_result'].get('review_flags') or [])
    finally:
        hub.close()


# ---------------------------------------------------------------- P1-18


class _Gateway:
    def __init__(self):
        self.base_url = 'http://127.0.0.1:18181'
        self.api_key = None
        self.timeout = 5
        self.calls = []

    def call(self, method, path, body=None, *, timeout=None):
        self.calls.append((method, path, body))
        return 200, {'ok': True}


@pytest.mark.parametrize('path,body', [
    ('/api/import-text', {'text': 'a', 'reset_before': True}),
    ('/api/import-file?filename=a.csv&reset=1', b'a,b'),
    ('/api/presets/run', {'preset_id': 'x'}),
])
def test_p1_18_non_control_clients_cannot_reset_via_import(path, body):
    gw = _Gateway()
    with mock.patch.dict(os.environ, {'MSG_TESTER_LIVE_CONTROL_IPS': '192.168.99.99'}):
        handler = web.make_tester_handler(
            gw, web.MockDownstreamStore(), {}, preset_catalog=[],
            batch_service=BatchService(parser_factory=lambda: (lambda _m: ([], ''))),
            money_batch_service=BatchService(domain='money_market', parser_factory=lambda: (lambda _m: ([], ''))),
        )
    server = web.TesterWebHTTPServer(('127.0.0.1', 0), handler)
    th = threading.Thread(target=server.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
    th.start()
    try:
        status = _call(server.server_port, 'POST', path, body)
    finally:
        server.shutdown()
        server.server_close()
    assert status == 403
    assert gw.calls == []


# ---------------------------------------------------------------- P1-19


@pytest.mark.parametrize('bad', ['../_cluster/settings?flat_settings=true#', '.', '..', 'a/b', 'idx?x', 'idx#', 'UPPER'])
def test_p1_19_update_config_rejects_unsafe_index(bad):
    svc = EsFuzzyService(use_env_credentials=False, es_index='hx_ok')
    with pytest.raises(ValueError, match='ES_INDEX_INVALID'):
        svc.update_config(es_index=bad)
    assert svc.es_index == 'hx_ok'
    assert not valid_es_index_name(bad)


def test_p1_19_update_config_accepts_valid_index():
    svc = EsFuzzyService(use_env_credentials=False, es_index='hx_ok')
    svc.update_config(es_index='hx_next-1.v2')
    assert svc.es_index == 'hx_next-1.v2'
    with pytest.raises(ValueError, match='BUSINESS_ES_INDEX_INVALID'):
        BusinessEsReader({'BUSINESS_ES_BASE_URL': 'http://127.0.0.1:9', 'BUSINESS_ES_INDEX': '..'}, remote=True)


# ---------------------------------------------------------------- P2-1


def test_p2_1_raw_repo_message_emitted_outside_session_lock_after_commit(clean_env):
    hub = _sandbox_hub()
    seen = []

    def emit(raw_input, *, session_id, session_epoch='', seq_hint=1):
        live = hub._sessions.get(('money_market', session_id))
        seen.append((raw_input.get('message_id'), live is not None and live['lock'].locked(), live['total_turns']))
        return []

    hub.emit_repo_raw_message_once = emit
    try:
        _money(hub, 'r1', '华夏合盈46号出7D 5000万 1.85%')
        assert seen and seen[0][1] is False and seen[0][2] == 1

        def broken(*_a, **_k):
            raise RuntimeError('DIFY_DOWN')

        hub._run_money_engine = broken
        with pytest.raises(RuntimeError):
            _money(hub, 'r2', '1.9%')
        assert [s[0] for s in seen] == ['r1']
    finally:
        hub.close()


# ---------------------------------------------------------------- P2-2


def test_p2_2_archived_message_analysis_side_output_is_decoded_losslessly():
    analysis = {'ocr_text_normalized': '图中 240210.IB 2.15 成交', 'ignored_reason': 'MEDIA_CAPTION',
                **{f'k{i}': 'v' * 30 for i in range(4000)}}
    side = workflow_side_json(analysis)
    assert '_hx_archive_v1' in side
    assert 'ocr_text_normalized' not in json.loads(side)  # 未解码时对消费端不可见
    restored = restore_message_analysis_side({}, {'message_analysis_json': side})
    assert restored['message_analysis'] == analysis
    partial = restore_message_analysis_side({'message_analysis': {'intent': 'x'}}, {'message_analysis_json': side})
    assert partial['message_analysis']['ocr_text_normalized'] == analysis['ocr_text_normalized']
    assert partial['message_analysis']['ignored_reason'] == 'MEDIA_CAPTION'
    # 损坏归档不覆盖结果
    assert restore_message_analysis_side({}, {'message_analysis_json': '{"_hx_archive_v1":"!!"}'}) == {}
