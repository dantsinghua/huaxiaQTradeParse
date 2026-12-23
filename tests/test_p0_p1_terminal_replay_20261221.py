"""P0/P1/P2 回归验收：终端会话号、回放资源隔离、队列额度退避、候选预处理、批量导入、UI 与联测收口。"""
from __future__ import annotations

import copy
import http.client
import io
import json
import re
import shutil
import subprocess
import threading
import time
import zlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from openpyxl import Workbook

from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyRunError
from huaxia.corpus_io import decode_uploaded_messages
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.money_fields import MONEY_DOMAIN
from huaxia.msg_receiver_service import SessionEngineHub, apply_turn_review
from huaxia.persistence import UnifiedRelationalStore, epoch_ms_now
from huaxia.terminal_messages import (
    MAX_TERMINAL_SESSION_ID_LEN,
    TERMINAL_HEADERS,
    order_terminal_items,
    terminal_session_id,
)
from huaxia.tester_batch import BatchJob
from huaxia.tester_batch_io import _terminal_columns, import_workbook, terminal_workbook_messages
from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_protocol import normalize_live_message
from huaxia.tester_live_runtime import LiveChannel
from huaxia.tester_replay import ReplayRegistry
from huaxia.workflow_candidates import workflow_candidates
from scripts.spot_eval.bank_review import FEEDBACK_COLUMN
from scripts.spot_eval.fields import BATCH_FIELDS

ROOT = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------------------
# 1. P0-3: Authoritative money post-OCR ES enrichment
# ---------------------------------------------------------------------------
class _FakeDifyClient:
    def __init__(self, parsed, proof):
        self._parsed = parsed
        self._proof = proof

    def parse(self, message, prev_state, history, **kwargs):
        return copy.deepcopy(self._parsed), dict(self._proof)


def test_p0_3_authoritative_money_post_ocr_enriches_es_and_mq(monkeypatch):
    es = EsFuzzyService()
    hub = SessionEngineHub(engine_mode='auto', llm_enabled=True, es_service=es, tester_sandbox=False)
    try:
        mid = 'msg-ocr-1'
        ocr_text = '汇盈2号借7D 5000万 1.55%'
        inq = {
            'inquiry_id': 'i-ocr-1',
            'status': 'draft',
            'version': 1,
            'created_message_id': mid,
            'updated_message_id': mid,
            'fields': {
                'funding_direction': '借',
                'tenor': '7D',
                'amount_wan': 5000,
                'rate_pct': 1.55,
                'our_account_raw': '汇盈2号',
            },
        }
        state = {
            'schema_version': 'context-1.0',
            'conversation_id': 'sess-ocr',
            'source_account_id': 'acct-1',
            'business_date': '2026-12-21',
            'version': 1,
            'sources': {mid: {'ocr_text_normalized': ocr_text}},
            'seen_message_ids': [mid],
            'quotes': [],
            'inquiries': [inq],
            'deals': [],
        }
        parsed = {
            'schema_version': 'context-1.0',
            'message_id': mid,
            'processing_status': 'ok',
            'message_intents': ['INQUIRY'],
            'message_analysis': {'ocr_text_normalized': ocr_text, 'llm_invoked': True},
            'current_results': [inq],
            'quote_results': [],
            'deal_results': [],
            'collateral_results': [],
            'business_rows': [{'intent_category': '询价', 'inquiry_id': 'i-ocr-1'}],
            'money_rows': [],
            'money_row_links': [],
            'es_entity_recognitions': {'domain': 'money_market', 'items': [], 'slots': {}, 'bond_lookup': {}},
            'state': state,
        }
        proof = {'workflow_id': 'wf-money', 'workflow_run_id': 'run-ocr-1', 'total_tokens': 100}
        hub._dify_clients['money_market'] = _FakeDifyClient(parsed, proof)

        fake_ent = {
            'entity_type': 'plan',
            'entity_type_label': '理财产品',
            'entity_id': 'prod-hy2',
            'code': 'HY002',
            'primary_key': 'PK-HY002',
            'short_name': '汇盈2号',
            'full_name': '华夏理财汇盈2号',
            'matched_on': 'short_name',
            'matched_field_label': '简称',
            'matched_value': '汇盈2号',
            'match_stage': 'exact',
            'match_stage_label': '精确匹配',
            'score': 0.99,
        }
        fuzzy_calls = []

        def fake_fuzzy_cached(payload, **kwargs):
            fuzzy_calls.append(payload.get('text') or '')
            return {
                'protocol': 'huaxia.entity-fuzzy.v1',
                'matches': [{
                    **fake_ent,
                    'text': '汇盈2号',
                    'matched_text': '汇盈2号',
                    'start': 0,
                    'end': 4,
                    'match_status': 'matched',
                }],
                'grouped_matches': {'product': [fake_ent]},
            }

        monkeypatch.setattr(es, 'fuzzy_match_cached', fake_fuzzy_cached)
        monkeypatch.setattr(es, 'fuzzy_match', fake_fuzzy_cached)
        seen_mq_fuzzy = []

        def spy_build_mq(*args, **kwargs):
            seen_mq_fuzzy.append((kwargs.get('fuzzy_service'), kwargs.get('es_resolved')))
            return []

        monkeypatch.setattr('huaxia.msg_receiver_service.build_repo_mq_messages', spy_build_mq)

        # 1) Pure-image/OCR turn (raw_text empty, Dify produces ocr_text_normalized)
        # 2026-12-23 口径（conversation_storage.money_write_day）：返回状态中的 source_account_id/conversation_id 须与请求作用域一致。
        turn = hub.parse_message({
            'domain': 'money_market',
            'session_id': 'sess-ocr',
            'source_account_id': 'acct-1',
            'message_id': mid,
            'role': 'sent',
            'raw_text': '[/pic/ocr1.png]',
            'message_time': '2026-12-21T10:00:00+08:00',
        })
        assert len(fuzzy_calls) >= 1
        assert any(ocr_text in c or '汇盈2号' in c for c in fuzzy_calls)
        assert turn['message']['raw_text'] == '[/pic/ocr1.png]'
        assert turn['engine_result']['es_entity_recognitions']['slots']['our_account']['code'] == 'HY002'
        assert seen_mq_fuzzy[-1][0] is es
        assert seen_mq_fuzzy[-1][1]['slots']['our_account']['code'] == 'HY002'

        # 2) Text-only authoritative turn (no OCR added) does NOT trigger redundant post-OCR ES resolve
        calls_after_ocr = len(fuzzy_calls)
        mid2 = 'msg-text-2'
        parsed2 = copy.deepcopy(parsed)
        parsed2['message_id'] = mid2
        parsed2['message_analysis'] = {'llm_invoked': True}
        parsed2['state']['conversation_id'] = 'sess-text'
        parsed2['state']['sources'] = {mid2: {}}
        parsed2['state']['seen_message_ids'] = [mid2]
        hub._dify_clients['money_market'] = _FakeDifyClient(parsed2, {'workflow_id': 'wf-money', 'workflow_run_id': 'run-2', 'total_tokens': 50})
        hub.parse_message({
            'domain': 'money_market',
            'session_id': 'sess-text',
            'source_account_id': 'acct-1',
            'message_id': mid2,
            'role': 'sent',
            'raw_text': '汇盈2号借7D 5000万 1.55%',
            'message_time': '2026-12-21T10:05:00+08:00',
        })
        assert len(fuzzy_calls) == calls_after_ocr
        assert seen_mq_fuzzy[-1][0] is None
    finally:
        hub.close()


# ---------------------------------------------------------------------------
# 2. P0-8: Background queue quota exhaustion backoff & consumer pause
# ---------------------------------------------------------------------------
def test_p0_8_quota_exhaustion_requeues_and_pauses_consumer(tmp_path):
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'quota.sqlite3')
    hub = SessionEngineHub(engine_mode='dsl', db_store=store, start_background_workers=False)
    hub._quota_pause_seconds = 30.0
    try:
        now_ms = epoch_ms_now()
        for idx, sid in enumerate(('sess-q1', 'sess-q2'), 1):
            mid = f'qm-{idx}'
            disp = {
                'domain': 'spot_bond',
                'session_id': sid,
                'message_id': mid,
                'role': 'sent',
                'raw_text': '25测试01 2.10 bid',
                'message_time': '2026-12-21T10:00:00+08:00',
            }
            store.precheck_or_enqueue_qidian_batch(
                source_id='src-1',
                batch_id=f'batch-{idx}',
                payload_sha256=f'sha-{idx}',
                status_meta={},
                observed_iso='2026-12-21T10:00:00+08:00',
                msg_entries=[{
                    'message_id': mid,
                    'domain': 'spot_bond',
                    'session_id': sid,
                    'source_sequence': 1,
                    'occurred_at_ms': now_ms - 1000 + idx,
                    'dispatch_payload': disp,
                    'immutable_sha256': f'im-{idx}',
                }],
                ingest_mode='async',
            )
        # Push qm-1 attempts to 5 so the next claim is attempt 6 (would dead-letter on ordinary error)
        with store._driver.transaction(write=True) as cur:
            cur.execute("UPDATE hx_qidian_messages SET attempts=5 WHERE message_id='qm-1'")

        lock = threading.Lock()
        active: set[str] = set()
        parse_calls = []

        def fail_quota(disp):
            parse_calls.append(disp['message_id'])
            raise DifyRunError('insufficient_quota: monthly quota exceeded', run_id='r-q1')

        with patch.object(hub, 'parse_message', side_effect=fail_quota):
            # First claim hits quota -> returns False, requeues qm-1 (NOT failed!), pauses consumer
            assert hub._bg_claim_and_parse_one(lock, active) is False
            assert parse_calls == ['qm-1']

            with store._driver.transaction(write=False) as cur:
                cur.execute("SELECT status, attempts, available_at_ms, last_error FROM hx_qidian_messages WHERE message_id='qm-1'")
                row1 = cur.fetchone()
                cur.execute("SELECT status, attempts FROM hx_qidian_messages WHERE message_id='qm-2'")
                row2 = cur.fetchone()
            assert row1['status'] == 'queued'
            assert row1['attempts'] == 6
            assert row1['available_at_ms'] >= now_ms + 50_000
            assert DIFY_QUOTA_EXHAUSTED in (row1['last_error'] or '')
            assert row2['status'] == 'queued' and row2['attempts'] == 0

            # While cooldown is active, consumer does NOT claim qm-2 or burn attempts
            assert hub._bg_claim_and_parse_one(lock, active) is False
            assert parse_calls == ['qm-1']

        # Expire pause cooldown -> consumer resumes and claims qm-2 cleanly
        with hub._quota_pause_lock:
            hub._quota_paused_until = 0.0
        with patch.object(hub, 'parse_message', side_effect=lambda d: parse_calls.append(d['message_id'])):
            assert hub._bg_claim_and_parse_one(lock, active) is True
            assert parse_calls == ['qm-1', 'qm-2']
    finally:
        hub.close()


# ---------------------------------------------------------------------------
# 3. 16.1: terminal_session_id <= 110 + SQLite hx_inquiries roundtrip
# ---------------------------------------------------------------------------
def test_16_1_terminal_session_id_cap_and_sqlite_roundtrip(tmp_path):
    assert terminal_session_id('本甲', '外甲') == '本甲-外甲'
    assert terminal_session_id('本甲', '外甲', '乙机构', 'QT用户') == '本甲-外甲-乙机构-QT用户'

    exact_110 = terminal_session_id('a' * 54, 'b' * 55)
    assert len(exact_110) == 110 and exact_110 == ('a' * 54 + '-' + 'b' * 55)

    over_110 = terminal_session_id('a' * 55, 'b' * 56)
    assert len(over_110) <= MAX_TERMINAL_SESSION_ID_LEN == 110
    assert '~' in over_110

    very_long = terminal_session_id('交易员' * 20, '对手方' * 20, '超长金融机构名称股份有限公司' * 4, 'QT机构用户')
    assert len(very_long) <= 110
    assert not any(c in very_long for c in '/#?%')

    unsafe = terminal_session_id('a/b', 'c#d', 'e?f', 'g%h')
    assert len(unsafe) <= 110
    assert not any(c in unsafe for c in '/#?%')

    # SQLite hx_inquiries + hx_sessions INNER JOIN & purge roundtrip
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'sid_110.sqlite3')
    try:
        ts = '2026-12-21T10:00:00+08:00'
        inq = {
            'inquiry_id': 'si-test-1',
            'status': 'active',
            'version': 1,
            'fields': {
                'bond_code': '242580034',
                'market': 'IB',
                'bond_name': '25成都银行永续债01',
                'our_direction': 'bid',
                'bid_yield_pct': 2.55,
                'bid_volume_wan': 2000,
            },
        }
        store.record_turn_and_outbox(
            domain='spot_bond',
            session_id=very_long,
            our_party='交易员',
            counterparty='对手方',
            session_epoch='ep1',
            total_turns=1,
            state={'inquiries': [inq], 'deals': []},
            history=[],
            states_by_date={},
            histories_by_date={},
            created_at=ts,
            updated_at=ts,
            turn_no=1,
            execution_engine='dsl',
            message={'message_id': 'm-long-1', 'message_time': ts, 'raw_text': 'test', 'message_direction': 'sent'},
            ui_view={'turn_no': 1},
            engine_result={'current_results': [inq], 'business_rows': []},
        )
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT session_id FROM hx_inquiries WHERE inquiry_id=?', ('si-test-1',))
            row = cur.fetchone()
        assert row is not None and row['session_id'] == very_long
        listed = store.query_inquiries(domain='spot_bond', session_id=very_long)
        assert listed['total'] == 1 and listed['items'][0]['session_id'] == very_long
        assert store.reset_session('spot_bond', very_long, 'ep2', purge=True)
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT COUNT(*) AS cnt FROM hx_inquiries WHERE domain=?', ('spot_bond',))
            assert cur.fetchone()['cnt'] == 0
    finally:
        store.close()


# ---------------------------------------------------------------------------
# 4. 16.2 & 16.3: Replay thread non-leak, LRU cap, MQ skip, HTTPException, BatchJob snapshot cap
# ---------------------------------------------------------------------------
def test_16_2_new_replay_engine_does_not_leak_background_threads():
    hub = SessionEngineHub(engine_mode='dsl', tester_sandbox=True, start_background_workers=False)
    try:
        from collections import Counter
        before_names = Counter(t.name for t in threading.enumerate())
        before_count = threading.active_count()
        engines = [hub.new_replay_engine() for _ in range(5)]
        try:
            after_names = Counter(t.name for t in threading.enumerate())
            after_count = threading.active_count()
            delta_names = list((after_names - before_names).elements())
            assert after_count == before_count, f'Leaked threads: {delta_names}'
            assert not any(n.startswith('mq-outbox-retry') for n in delta_names)
            assert not any(n.startswith('hx-review-') for n in delta_names)
            for eng in engines:
                assert eng.bond_pipeline is None and eng.repo_pipeline is None
                assert eng._replay_mode is True
        finally:
            for eng in engines:
                eng.close()
    finally:
        hub.close()


def test_16_2_replay_mode_skips_mq_raw_and_quebee_outbound(monkeypatch):
    es = EsFuzzyService()
    hub = SessionEngineHub(engine_mode='auto', llm_enabled=True, tester_sandbox=True, es_service=es)
    try:
        spot_state = {
            'schema_version': 'spot-bond-context-1.0',
            'conversation_id': 's-rep',
            'source_account_id': 'acct-1',
            'business_date': '2026-12-21',
            'version': 1,
            'sources': {},
            'seen_message_ids': ['m-sp-1'],
            'quotes': [],
            'inquiries': [],
            'deals': [],
        }
        spot_parsed = {
            'schema_version': 'spot-bond-context-1.0',
            'message_id': 'm-sp-1',
            'processing_status': 'ok',
            'message_intents': ['INQUIRY'],
            'business_rows': [{'bond_code': '242580034.IB'}],
            'state': spot_state,
        }
        money_state = {
            'schema_version': 'context-1.0',
            'conversation_id': 's-rep-m',
            'source_account_id': 'acct-1',
            'business_date': '2026-12-21',
            'version': 1,
            'sources': {},
            'seen_message_ids': ['m-mm-1'],
            'quotes': [],
            'inquiries': [],
            'deals': [],
        }
        money_parsed = {
            'schema_version': 'context-1.0',
            'message_id': 'm-mm-1',
            'processing_status': 'ok',
            'message_intents': ['INQUIRY'],
            'business_rows': [{'intent_category': '询价'}],
            'money_rows': [],
            'money_row_links': [],
            'state': money_state,
        }
        hub._dify_clients['spot_bond'] = _FakeDifyClient(spot_parsed, {'workflow_id': 'wf-sp', 'workflow_run_id': 'run-sp', 'total_tokens': 0})
        hub._dify_clients['money_market'] = _FakeDifyClient(money_parsed, {'workflow_id': 'wf-mm', 'workflow_run_id': 'run-mm', 'total_tokens': 0})

        eng = hub.new_replay_engine()
        try:
            monkeypatch.setattr(eng, 'emit_repo_raw_message_once', Mock(side_effect=AssertionError('must skip raw MQ in replay')))
            monkeypatch.setattr('huaxia.msg_receiver_service.build_quebee_mq_messages', Mock(side_effect=AssertionError('must skip Quebee MQ in replay')))
            monkeypatch.setattr('huaxia.msg_receiver_service.build_repo_mq_messages', Mock(side_effect=AssertionError('must skip Repo MQ in replay')))

            t_sp = eng.parse_message({
                'domain': 'spot_bond', 'session_id': 's-rep', 'message_id': 'm-sp-1',
                'role': 'sent', 'raw_text': '25成都银行永续债01 2.55 bid', 'message_time': '2026-12-21T10:00:00+08:00',
            })
            assert t_sp['workflow_id'] == 'wf-sp' and t_sp['workflow_run_id'] == 'run-sp'
            assert t_sp['business_rows'] == [{'bond_code': '242580034.IB'}]

            # 2026-12-23 口径（conversation_storage.money_write_day）：返回状态 source_account_id 须与请求作用域匹配。
            t_mm = eng.parse_message({
                'domain': 'money_market', 'session_id': 's-rep-m', 'source_account_id': 'acct-1', 'message_id': 'm-mm-1',
                'role': 'sent', 'raw_text': '借7D 5000万 1.55%', 'message_time': '2026-12-21T10:01:00+08:00',
            })
            assert t_mm['workflow_id'] == 'wf-mm' and t_mm['workflow_run_id'] == 'run-mm'
            assert t_mm['business_rows'] == [{'intent_category': '询价'}]
        finally:
            eng.close()
    finally:
        hub.close()


def test_16_2_and_16_3_replay_registry_lru_cap_and_http_exception():
    owner = SimpleNamespace(
        _config_lock=threading.RLock(),
        _dify_clients={'spot_bond': object()},
        llm_enabled=True,
        _workflow_cfg={'spot_bond': {'timeout': 30}},
        workflow_revision={'spot_bond': 1, 'money_market': 1},
        _own_identity={'v': 1},
        _own_identity_profile=lambda: {'v': 1},
    )
    created: list[Mock] = []

    def factory():
        eng = Mock()
        eng.parse_message.return_value = {'workflow_id': 'w1', 'workflow_run_id': 'r1'}
        created.append(eng)
        return eng

    reg = ReplayRegistry(owner, factory, max_engines=2)
    try:
        c1, r1 = reg.handle({'action': 'begin', 'domain': 'spot_bond'})
        c2, r2 = reg.handle({'action': 'begin', 'domain': 'spot_bond'})
        assert (c1, c2) == (200, 200)
        # Touch h1 so h2 becomes LRU
        ct, _ = reg.handle({'action': 'turn', 'handle': r1['handle'], 'message': {'session_id': 's', 'message_id': 'm1'}})
        assert ct == 200
        # Begin 3rd -> must evict h2 (LRU) and close created[1]
        c3, r3 = reg.handle({'action': 'begin', 'domain': 'spot_bond'})
        assert c3 == 200
        assert len(reg.scopes) == 2
        created[1].close.assert_called_once()
        created[0].close.assert_not_called()
        assert reg.handle({'action': 'turn', 'handle': r2['handle'], 'message': {'session_id': 's', 'message_id': 'm2'}}) == (409, {'error': 'REPLAY_CLOSED'})

        # 16.3: HTTPException / ConnectionError / TimeoutError return structured 502 JSON instead of crashing
        for idx, exc in enumerate((
            http.client.IncompleteRead(b'part'),
            http.client.BadStatusLine('bad'),
            ConnectionError('conn reset'),
            TimeoutError('read timed out'),
        ), 10):
            created[0].parse_message.side_effect = exc
            code, body = reg.handle({'action': 'turn', 'handle': r1['handle'], 'message': {'session_id': 's', 'message_id': f'm{idx}'}})
            assert code == 502 and body['error'] == 'REPLAY_FAILED'
            assert reg.scopes[r1['handle']].users == 0
    finally:
        reg.close()


def test_16_2_batch_job_turn_snapshots_byte_cap():
    items = [
        {'mid': f'm{i}', 'sender': 'a', 'seq': i, 'time': '', 'sheet': 's', 'row': i + 1, 'text': f't{i}', 'session': 's1'}
        for i in range(1, 11)
    ]
    job = BatchJob('raw', items, domain='spot_bond', max_snapshot_bytes=300)
    for i in range(1, 11):
        payload = zlib.compress(json.dumps({'turn_no': i, 'domain': 'spot_bond', 'blob': f'val-{i}-' + ('x' * 500)}).encode(), 1)
        assert len(payload) < 120
        with job.lock:
            job._store_turn(f'm{i}', {'turn_no': i, 'domain': 'spot_bond'}, payload)
    assert job._turn_snapshots_bytes <= 300
    assert 'm1' not in job.turn_snapshots
    assert 'm10' in job.turn_snapshots
    assert job.detail('m10')['turn']['turn_no'] == 10
    assert 'turn' not in job.detail('m1')

    # Single snapshot larger than cap is not stored and never exceeds cap
    huge = b'x' * 350
    with job.lock:
        job._store_turn('m9', {'turn_no': 9, 'domain': 'spot_bond'}, huge)
    assert job._turn_snapshots_bytes <= 300
    assert 'm9' not in job.turn_snapshots


# ---------------------------------------------------------------------------
# 5. 16.4 & P2-6: workflow_candidates control chars, >4K chunking, pure ack skip
# ---------------------------------------------------------------------------
def test_16_4_workflow_candidates_control_chars_chunking_and_ack_skip():
    # 1) Pure ack / chitchat skips ES completely
    svc = Mock()
    svc.fuzzy_match_cached.side_effect = AssertionError('pure ack must not call ES')
    for ack in ('好', '好的', 'ok', 'OK!', '收到', '1', '谢谢', '嗯', '好的，收到，谢谢！', '  \x00\x07  '):
        assert workflow_candidates(svc, 'spot_bond', {'raw_text': ack}, []) is None
        assert workflow_candidates(svc, 'money_market', {'raw_text': ack}, []) is None

    # Non-ack short messages MUST still call ES
    for expected_type, substantive in (
        ('bond', '11'),
        ('bond', '1105001'),
        (None, '好的，汇盈2号'),
        ('bond', '25城投01'),
        ('bond', '业务投影'),
    ):
        m_svc = Mock()
        m_svc.fuzzy_match_cached.return_value = {'matches': [{'entity_type': 'bond', 'code': '1105001.IB', 'name': '测试'}]}
        res = workflow_candidates(m_svc, 'spot_bond', {'raw_text': substantive}, [])
        if expected_type is None:
            # 没有发言方向的账号片段不可当作债券发给检索服务。
            assert m_svc.fuzzy_match_cached.call_count == 0 and res is None
        else:
            assert m_svc.fuzzy_match_cached.call_count == 1
            assert res and res['records']

    # 2) Control chars stripped before ES query (keeps \n, \r, \t)
    real_es = EsFuzzyService()
    # First confirm security_blocked raw message still skips ES
    with patch.object(real_es, 'fuzzy_match_cached', wraps=real_es.fuzzy_match_cached) as spy_blk:
        assert workflow_candidates(real_es, 'money_market', {'raw_text': '汇盈2号\x00\x07\x1f\t借7D\n5000万'}, []) is None
        assert spy_blk.call_count == 0
    # When prompt guard allows the message, ASCII control chars are stripped before fuzzy_match_cached
    with (
        patch('huaxia.workflow_candidates.scan_prompt_input', return_value={'verdict': 'allow'}),
        patch.object(real_es, 'fuzzy_match_cached', wraps=real_es.fuzzy_match_cached) as spy,
    ):
        res = workflow_candidates(real_es, 'money_market', {'raw_text': '汇盈2号\x00\x07\x1f\x7f\t借7D\n5000万', 'message_direction': 'sent'}, [])
        assert spy.call_count == 1
        sent_text = spy.call_args.args[0]['text']
        assert '\x00' not in sent_text and '\x07' not in sent_text and '\x1f' not in sent_text and '\x7f' not in sent_text
        from huaxia.workflow_candidates import _sanitize_query_text
        cleaned = _sanitize_query_text('汇盈2号\x00\x07\x1f\x7f\t借7D\n5000万')
        assert '\t' in cleaned and '\n' in cleaned
        assert spy.call_args.args[0]['entity_types'] == ['plan']
        assert '\t' in sent_text and '\n' not in sent_text
        assert not (res or {}).get('es_warnings')

    # 3) Long message (> 4000 chars): line-aligned AND continuous chunking, offset adjustment, dedup, no cache mutation
    long_lines = '\n'.join([f'第{i:03d}行 25城投{i:02d} 2.15* 出2000万 AAA' + (' 备注' * 10) for i in range(120)])
    assert len(long_lines) > 4000
    cached_hit = {'entity_type': 'bond', 'entity_id': 'b-1', 'code': '250001.IB', 'name': '25城投01', 'start': 5, 'end': 11, 'score': 0.95}
    seen_chunks = []

    def chunk_lookup(query, respect_circuit_breaker=True):
        assert len(query['text']) <= 3800
        seen_chunks.append(query['text'])
        return {'matches': [cached_hit]}

    chunk_svc = SimpleNamespace(fuzzy_match_cached=chunk_lookup)
    merged = workflow_candidates(chunk_svc, 'money_market', {'raw_text': long_lines}, [])
    assert len(seen_chunks) >= 2
    assert not merged.get('es_warnings')
    assert len(merged['fuzzy_matches']) == len(seen_chunks)
    # Adjusted offsets differ per chunk, and cached_hit dict was NOT mutated!
    assert cached_hit['start'] == 5 and cached_hit['end'] == 11
    assert merged['fuzzy_matches'][0]['start'] == 5
    assert merged['fuzzy_matches'][1]['start'] > 5

    # Overlapping no-newline long text deduplicates identical adjusted spans
    continuous = 'A' * 3750 + 'TARGET' + 'B' * 1500
    assert len(continuous) > 4000
    overlap_chunks = []

    def overlap_lookup(query, respect_circuit_breaker=True):
        t = query['text']
        assert len(t) <= 3800
        overlap_chunks.append(t)
        pos = t.find('TARGET')
        if pos >= 0:
            return {'matches': [{'entity_type': 'plan', 'entity_id': 'p-tgt', 'text': 'TARGET', 'start': pos, 'end': pos + 6, 'score': 0.9}]}
        return {'matches': []}

    ov_svc = SimpleNamespace(fuzzy_match_cached=overlap_lookup)
    unrelated = workflow_candidates(ov_svc, 'money_market', {'raw_text': continuous}, [])
    assert unrelated['fuzzy_matches'] == [] and len(overlap_chunks) == 2
    overlap_chunks.clear()
    owner_prefix = '我方账户：'

    ov_res = workflow_candidates(ov_svc, 'money_market', {'raw_text': owner_prefix + continuous, 'message_direction': 'sent'}, [])
    assert len(overlap_chunks) == 2
    assert len(ov_res['fuzzy_matches']) == 1
    assert ov_res['fuzzy_matches'][0]['entity_type'] == 'plan'

    assert ov_res['fuzzy_matches'][0]['start'] == 3750 + len(owner_prefix) and ov_res['fuzzy_matches'][0]['end'] == 3756 + len(owner_prefix)


# ---------------------------------------------------------------------------
# 6. 16.5: order_terminal_items partial metadata compatibility grouping
# ---------------------------------------------------------------------------
def _mk_item(row, org='', kind=''):
    return {
        'our': '本甲', 'peer': '外甲', 'peer_org': org, 'peer_type': kind,
        'time': f'2026-12-21T10:00:{row:02d}+08:00', 'tab': 0, 'row': row,
    }


def test_16_5_order_terminal_items_partial_metadata_no_phantom_and_no_false_merge():
    # Previously created phantom 3rd session: ('A',''), ('','T1'), ('','') -> 3 different sessions!
    items_1 = [_mk_item(1, 'A', ''), _mk_item(2, '', 'T1'), _mk_item(3, '', '')]
    order_terminal_items(items_1)
    assert len({x['session'] for x in items_1}) == 1
    assert items_1[0]['session'] == terminal_session_id('本甲', '外甲', 'A', 'T1')
    assert [x['seq'] for x in items_1] == [1, 2, 3]

    # Distinct concrete orgs with partial rows that uniquely match each concrete org
    items_2 = [_mk_item(1, 'A', 'T1'), _mk_item(2, 'B', 'T2'), _mk_item(3, 'A', ''), _mk_item(4, '', 'T2')]
    order_terminal_items(items_2)
    assert items_2[0]['session'] == items_2[2]['session'] == terminal_session_id('本甲', '外甲', 'A', 'T1')
    assert items_2[1]['session'] == items_2[3]['session'] == terminal_session_id('本甲', '外甲', 'B', 'T2')

    # Concrete ('A', 'T1') + partial ('A', '') + separate known org ('B', '') -> 2 sessions, never merges A & B
    items_3 = [_mk_item(1, 'A', 'T1'), _mk_item(2, 'B', ''), _mk_item(3, 'A', '')]
    order_terminal_items(items_3)
    assert items_3[0]['session'] == items_3[2]['session'] == terminal_session_id('本甲', '外甲', 'A', 'T1')
    assert items_3[1]['session'] == terminal_session_id('本甲', '外甲', 'B', '')

    # Incompatible partial types stay 2 distinct sessions
    items_4 = [_mk_item(1, 'A', 'T1'), _mk_item(2, '', 'T2')]
    order_terminal_items(items_4)
    assert items_4[0]['session'] != items_4[1]['session']

    # Ambiguous partial row compatible with two distinct known orgs MUST raise ValueError
    for bad_items in (
        [_mk_item(1, 'A', ''), _mk_item(2, 'B', 'T1'), _mk_item(3, '', 'T1')],
        [_mk_item(1, 'A', ''), _mk_item(2, 'B', ''), _mk_item(3, '', 'T1')],
        [_mk_item(1, 'A', 'T1'), _mk_item(2, 'B', 'T1'), _mk_item(3, '', 'T1')],
    ):
        with pytest.raises(ValueError, match='同名会话'):
            order_terminal_items(bad_items)


# ---------------------------------------------------------------------------
# 7. 16.6 & P2-9: _terminal_columns feedback mapping & 4-col trailing blanks
# ---------------------------------------------------------------------------
def _xlsx_bytes(rows):
    wb = Workbook()
    ws = wb.active
    for r in rows:
        ws.append(r)
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def test_16_6_terminal_columns_feedback_and_four_col_trailing_blanks():
    header = [*TERMINAL_HEADERS, *BATCH_FIELDS[5:], '行方标注复核', FEEDBACK_COLUMN, '行方核对范围']
    cols, mode = _terminal_columns(header, 'auto', 0, 1, money=False)
    assert mode == 'gold'
    assert cols['reason'] == header.index('行方标注复核')
    assert cols['bank_feedback'] == header.index(FEEDBACK_COLUMN)
    assert cols['bank_scope'] == header.index('行方核对范围')

    # Full import_workbook roundtrip with terminal gold + bank feedback + bank scope
    gold_cells = [''] * len(BATCH_FIELDS[5:])
    row_three = ['发送', '本甲', 'QT用户', '外甲', '', '乙机构', '2026-12-21 10:00:00', '25示例01 2.15 bid', *gold_cells, '', '方向有误', '三类']
    row_plain = ['发送', '本甲', 'QT用户', '外甲', '', '乙机构', '2026-12-21 10:01:00', '普通消息', *gold_cells, '', '', '普通']
    imp_mode, items = import_workbook('term_fb.xlsx', _xlsx_bytes([header, row_three, row_plain]), domain='spot_bond')
    assert imp_mode == 'gold'
    assert items[0].get('bank_input') is True
    assert items[0]['gold'][0]['bank_feedback'] == '方向有误'
    assert not items[1].get('bank_input')

    # Invalid ordinary scope with non-empty feedback is rejected
    bad_row = ['发送', '本甲', 'QT用户', '外甲', '', '乙机构', '2026-12-21 10:02:00', '坏消息', *gold_cells, '', '方向有误', '普通']
    with pytest.raises(ValueError, match='普通范围不能填写三类反馈'):
        import_workbook('term_fb_bad.xlsx', _xlsx_bytes([header, bad_row]), domain='spot_bond')

    # 4-col XLSX with trailing blank columns must NOT be rejected by terminal_workbook_messages as malformed 8-col!
    four_col_trailing = _xlsx_bytes([
        ['消息角色', '我方', '对方', '消息内容', '', '', '', '', ''],
        ['我方', '甲', '乙', '25测试01 2.10 bid', '', '', '', '', ''],
    ])
    assert terminal_workbook_messages('four.xlsx', four_col_trailing) is None

    # Genuine malformed 8-col header (8 non-empty columns starting with 消息角色) MUST still be rejected
    bad_eight_col = _xlsx_bytes([
        ['消息角色', '姓名', '错列', '对方姓名', '备注名', '对方机构', '消息时间', '消息内容', '', ''],
        ['发送', '甲', 'QT用户', '乙', '', '丙', '2026-12-21 10:00:00', 'hi'],
    ])
    with pytest.raises(ValueError, match='八列表头或列次序错误'):
        terminal_workbook_messages('bad8.xlsx', bad_eight_col)


# ---------------------------------------------------------------------------
# 8. 16.7 & P2-9: frontend/js/app.js session ID parity & stale selectedTurnIdx fix
# ---------------------------------------------------------------------------
@pytest.mark.skipif(shutil.which('node') is None, reason='Node.js unavailable')
def test_16_7_frontend_session_id_hash_parity_and_stale_index_fix():
    app_js = (ROOT / 'frontend/js/app.js').read_text(encoding='utf-8')

    # Syntax check
    chk = subprocess.run(['node', '--check', str(ROOT / 'frontend/js/app.js')], capture_output=True, text=True, timeout=15)
    assert chk.returncode == 0, chk.stderr

    # Extract buildTerminalSessionId / sha256HexSync / capSessionId and verify bit-for-bit parity with Python
    start_sid = app_js.index('const TERMINAL_SESSION_ID_MAX_LEN =')
    end_sid = app_js.index('function previewSessionId(')
    sid_code = app_js[start_sid:end_sid]

    cases = [
        ('本甲', '外甲', '', ''),
        ('本甲', '外甲', '乙机构', 'QT用户'),
        ('a~b-c', 'd-e~f', 'g/h', 'i#j'),
        ('a/b', 'c#d', 'e?f', 'g%h'),
        ('a' * 54, 'b' * 55, '', ''),
        ('a' * 55, 'b' * 56, '', ''),
        ('交易员' * 20, '对手方' * 20, '超长金融机构名称股份有限公司' * 4, 'QT机构用户'),
    ]
    node_sid = sid_code + """
    const cases = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
    const out = cases.map(c => buildTerminalSessionId(c[0], c[1], c[2], c[3]));
    process.stdout.write(JSON.stringify(out));
    """
    run1 = subprocess.run(['node', '-e', node_sid], input=json.dumps(cases), capture_output=True, text=True, timeout=15, check=True)
    js_ids = json.loads(run1.stdout)
    py_ids = [terminal_session_id(*c) for c in cases]
    assert js_ids == py_ids
    assert all(len(s) <= 110 and not any(ch in s for ch in '/#?%') for s in js_ids)

    # Extract renderMoneyTurnResult and verify clicking inquiry row works AFTER loadEarlierTurns prepends turns
    start_rm = app_js.index('function renderMoneyTurnResult(')
    end_rm = app_js.index('\nfunction renderMoneyPanels(', start_rm)
    rm_code = app_js[start_rm:end_rm]

    node_rm = """
    const assert = require('node:assert/strict');
    const escapeHtml = s => String(s ?? '');
    const formatSendTimeMs = () => '';
    const renderMoneyMqStreamPanel = () => {};
    let currentDomain = 'money_market';
    let selectedTurnIdx = 0;
    const mkTurn = (n, inq) => ({
      domain: 'money_market', session_id: 's-mm', session_epoch: '', turn_no: n,
      execution_engine: 'dsl',
      ui_view: { elapsed_ms: 1, role_label: '我方', money_inquiries: inq ? [inq] : [] },
    });
    const inq1 = { inquiry_id: 'inq-1', seq_no: 1, status: 'draft', version: 2, tenor: '7D', rate_pct: 1.55, amount_wan: 5000 };
    const turn3 = mkTurn(3, inq1);
    const sessionTurns = [turn3];
    const rows = [];
    const box = {
      set innerHTML(v) {
        rows.length = 0;
        const m = v.match(/data-inquiry-id="([^"]+)"/);
        if (m) {
          const cls = new Set();
          const btn = { disabled: false, attrs: {}, setAttribute(k, val) { this.attrs[k] = val; } };
          rows.push({
            dataset: { inquiryId: m[1] },
            classList: { contains: c => cls.has(c), toggle: (c, f) => f ? cls.add(c) : cls.delete(c) },
            querySelector: () => btn,
            onclick: null,
          });
        }
      },
      get rows() { return rows; },
    };
    const els = {
      'mm-inquiries-tbody': box,
      'btn-focus-all-money': { disabled: false, onclick: null },
      'mm-inquiries-wrap': { style: {} },
      'mm-inquiries-count': { textContent: '' },
      'session-id': { value: 's-mm' },
      'mm-inquiry-title': { textContent: '' },
      'mm-intent-label': { textContent: '' },
      'mm-inquiry-source': { textContent: '' },
      'mm-turn-indicator': { textContent: '', title: '' },
      'mm-engine-tag': { textContent: '' },
    };
    const document = { getElementById: k => els[k], querySelectorAll: () => [] };
    const projectedCalls = [];
    function projectMoneyInquiry(turns, idx, id) {
      projectedCalls.push({ len: turns.length, idx, id });
      return { ui_view: { inquiry_id: id, role_label: '我方' }, sourceTurns: [1, 3] };
    }
    const panelCalls = [];
    function renderMoneyPanels(t, focused) { panelCalls.push({ focused, id: t.ui_view.inquiry_id || null }); }
    """ + rm_code + """
    renderMoneyTurnResult(turn3);
    assert.equal(rows.length, 1);
    // Simulate loadEarlierTurns prepending 2 turns and shifting selectedTurnIdx from 0 -> 2
    sessionTurns.unshift(mkTurn(1, null), mkTurn(2, null));
    selectedTurnIdx += 2;
    assert.equal(sessionTurns[selectedTurnIdx], turn3);
    // Click inquiry row AFTER prepend -> must succeed with live index 2 (NOT stale 0!)
    rows[0].onclick();
    assert.equal(projectedCalls.length, 1);
    assert.deepEqual(projectedCalls[0], { len: 3, idx: 2, id: 'inq-1' });
    assert.equal(panelCalls[panelCalls.length - 1].focused, true);
    // Switch selectedTurnIdx away from turn3 -> stale click must be ignored
    selectedTurnIdx = 0;
    const before = projectedCalls.length;
    rows[0].onclick();
    assert.equal(projectedCalls.length, before);
    """
    run2 = subprocess.run(['node', '-e', node_rm], capture_output=True, text=True, timeout=15)
    assert run2.returncode == 0, run2.stderr


# ---------------------------------------------------------------------------
# 9. P2-6 / P2-9 / P3-4 cleanups: live_runtime, live_protocol, _check_tester_switch, apply_turn_review
# ---------------------------------------------------------------------------
def test_p2_live_runtime_uses_fuzzy_match_cached_with_circuit_breaker(tmp_path):
    inbox = LiveInbox(tmp_path / 'live_es.sqlite3', 'unit', reorder_ms=0, initial_mode='es_fuzzy')
    try:
        es = Mock()
        es.fuzzy_match.side_effect = AssertionError('must not bypass cache/circuit breaker')
        es.fuzzy_match_cached.return_value = {'matches': [{'code': '250001.IB'}]}
        engine = SimpleNamespace(es_service=es, max_workers=1, close=lambda: None)
        ch = LiveChannel(engine, inbox, collectors={'c1'})
        rec = normalize_live_message({
            'post_type': 'message', 'message_type': 'private', 'self_id': 'a1', 'user_id': 'p1',
            'target_id': 'p1', 'message_id': 'm-es-1', 'message_seq': 1, 'time': 1797408000,
            'message': '汇盈2号',
        }, collector_id='c1')
        assert inbox.admit(rec)[0] == 200
        task = inbox.claim()
        ch._run(task)
        es.fuzzy_match_cached.assert_called_once_with({'text': '汇盈2号', 'size': 10}, respect_circuit_breaker=True)
        es.fuzzy_match.assert_not_called()
    finally:
        inbox.close()


def test_p2_live_protocol_empty_primary_key_falls_back_to_alias():
    body = {
        'post_type': 'message',
        'message_type': 'private',
        'self_id': 'acct-1',
        'user_id': 'peer-1',
        'target_id': 'peer-1',
        'message_id': 'm-alias-1',
        'message_seq': 1,
        'time': 1797408000,
        'message': '测试',
        'our_party': '',
        'our': '本甲',
        'counterparty': '   ',
        'peer': '外甲',
        'counterparty_institution': '',
        'peer_org': '乙机构',
        'counterparty_type': None,
        'peer_type': 'QT用户',
        'counterparty_remark': '',
        'peer_remark': '常用备注',
    }
    norm = normalize_live_message(body, collector_id='c1')
    assert norm['our_party'] == '本甲'
    assert norm['counterparty'] == '外甲'
    assert norm['counterparty_institution'] == '乙机构'
    assert norm['counterparty_type'] == 'QT用户'
    assert norm['counterparty_remark'] == '常用备注'


def test_p3_check_tester_switch_rejects_top_level_dsl():
    hub = SessionEngineHub(
        engine_mode='auto',
        spot_mode='dify',
        spot_dify_url='http://127.0.0.1:9999',
        spot_dify_key='app-fake-key',
        tester_sandbox=True,
        tester_settings_snapshot={'ENGINE_MODE': 'auto'},
        start_background_workers=False,
    )
    try:
        assert hub._managed_tester is True
        assert hub.require_tester_dify is True
        with pytest.raises(ValueError, match='TESTER_DIFY_REQUIRED'):
            hub._check_tester_switch({'engine_mode': 'dsl'})
        with pytest.raises(ValueError, match='TESTER_DIFY_REQUIRED'):
            hub._check_tester_switch({'engine_mode': 'DSL', 'workflows': {}})
    finally:
        hub.close()


def test_p3_apply_turn_review_row_scoped_and_clears_old_flags():
    turn = {
        'risk_flags': [{'code': 'OLD_FLAG'}],
        'review_flags': [{'code': 'OLD_FLAG'}],
        'review_status': 'flagged',
        'parser': {'risk_flags': [{'code': 'OLD_FLAG'}], 'review_status': 'flagged'},
        'business_rows': [
            {'deal_id': 'd-1', 'risk_flags': ['OLD_FLAG'], 'risk_flags_text': 'OLD_FLAG'},
            {'deal_id': 'd-2', 'risk_flags': ['OLD_FLAG'], 'risk_flags_text': 'OLD_FLAG'},
        ],
    }
    # Row-scoped flag targets only d-2, not d-1
    apply_turn_review(turn, [{'code': 'DEAL_PRODUCT_CONFLICT', 'field': 'our_account', 'target_ref': 'd-2'}], 'flagged')
    assert turn['business_rows'][0]['risk_flags'] == []
    assert turn['business_rows'][0]['risk_flags_text'] == ''
    assert turn['business_rows'][1]['risk_flags'] == ['DEAL_PRODUCT_CONFLICT(our_account)']
    assert turn['business_rows'][1]['risk_flags_text'] == 'DEAL_PRODUCT_CONFLICT(our_account)'

    # Global flag + row-scoped flag combine cleanly
    apply_turn_review(
        turn,
        [
            {'code': 'GLOBAL_CHECK'},
            {'code': 'DEAL_PRODUCT_CONFLICT', 'target_ref': 'd-1'},
        ],
        'flagged',
    )
    assert turn['business_rows'][0]['risk_flags'] == ['GLOBAL_CHECK', 'DEAL_PRODUCT_CONFLICT']
    assert turn['business_rows'][1]['risk_flags'] == ['GLOBAL_CHECK']

    # Clearing flags wipes stale row risk_flags & risk_flags_text cleanly
    apply_turn_review(turn, [], 'cleared')
    assert turn['risk_flags'] == []
    assert turn['review_flags'] == []
    assert turn['review_status'] == 'cleared'
    assert turn['parser']['risk_flags'] == []
    assert all(r['risk_flags'] == [] and r['risk_flags_text'] == '' for r in turn['business_rows'])
