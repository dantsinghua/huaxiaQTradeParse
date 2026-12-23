"""隔离的单条接收、私聊身份和资金原始消息事务测试。"""
import json
from contextlib import closing

import pytest

from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.media_store import MediaStore
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore


MONEY = 'money_market'
SID = 'synthetic-private-01'
STRICT = 'four_elements_and_account'


@pytest.fixture
def hub(tmp_path, monkeypatch):
    monkeypatch.setenv('REPO_DEAL_CONDITION_RULE', '')
    with closing(SessionEngineHub(
        engine_mode='dsl', spot_engine_driver='dsl', repo_engine_driver='dsl', llm_enabled=False,
        db_store=UnifiedRelationalStore.from_sqlite(), es_service=EsFuzzyService(use_env_credentials=False),
        kafka_bootstrap_servers='', tester_sandbox=True, tester_settings_snapshot={},
        media_store=MediaStore(tmp_path / 'media'), max_sessions=16,
    )) as engine:
        yield engine


def body(mid='m1', **changes):
    return {
        'domain': MONEY, 'session_id': SID, 'our_party': '甲交易员', 'source_account_id': 'local-1',
        'counterparty': '乙交易员', 'counterparty_id': 'peer-1', 'message_id': mid,
        'message_time': '2026-12-21 09:30:01', 'role': 'sent', 'raw_text': '出隔夜1000万，利率1.63，能收吗',
        **changes,
    }


@pytest.mark.parametrize('server, message, deals', [
    ('', STRICT, 0), ('confirmed_or_oral', STRICT, 0), (STRICT, '', 0),
    (STRICT, 'confirmed_or_oral', 1), ('', '', 1),
])
def test_money_single_turn_uses_one_deal_rule_in_ledger_and_queue(hub, server, message, deals):
    hub.deal_condition_rule = server
    turn = hub.parse_message(body(raw_text='出隔夜1000万，利率1.63，成交', deal_condition_rule=message))
    state = hub.db_store.load_session(MONEY, SID)['state']
    assert len(state['inquiries']) == 1
    assert len(state.get('deals') or []) == deals
    records = [r for r in turn['mq_deliveries'] if r['route'] == 'repo_deal']
    assert sum(bool(r['payload']['data'].get('dealId')) for r in records) == deals
    assert turn['message'].get('deal_condition_rule', '') == (message or server)


@pytest.mark.parametrize('changes', [
    {'source_account_id': 'local-2'},
    {'self_id': 'local-2'},
    {'peer_id': 'peer-2'},
    {'source_account_id': 'local-2', 'im': {'self_id': 'local-1', 'peer_id': 'peer-1'}},
    {'source_account_id': 'local-2', 'reply_to_message_id': 'm1', 'message_time': '2026-12-22 09:30:01'},
    {'counterparty_id': 'peer-2'}, {'counterparty': '丙交易员'}, {'our_party': '丁交易员'},
    {'conversation_id': 'other-conversation'},
    {'route_decision': {'domain': 'spot_bond'}},
])
def test_explicit_private_identity_conflict_cannot_amend_existing_turn(hub, changes):
    hub.parse_message(body())
    with pytest.raises(ValueError):
        hub.parse_message(body('m2', raw_text='金额改为2000万', **changes))
    saved = hub.db_store.load_session(MONEY, SID)
    assert saved['total_turns'] == 1
    assert saved['state']['inquiries'][0]['fields']['amount_wan'] == 1000
    assert hub.db_store.find_repo_raw_message_outbox(SID, 'm2') is None
    assert hub.db_store.load_session('spot_bond', SID) is None


@pytest.mark.parametrize('domain', [MONEY, 'spot_bond'])
def test_tester_job_checks_private_account_after_session_reload(hub, domain):
    code, _ = hub.tester_jobs.submit(body(domain=domain, content_type='file'), wait=True)
    assert code == 200
    for n in range(16):
        hub._get_or_create_session(domain, f'other-{n}')
    assert (domain, SID) not in hub._sessions
    code, rejected = hub.tester_jobs.submit(
        body('m2', domain=domain, content_type='file', source_account_id='local-2'), wait=True)
    assert 400 <= code < 500 and rejected.get('error')
    assert hub.db_store.session_head(domain, SID)[1] == 1


@pytest.mark.parametrize('override', [{'target_parser': 'bond_parser'}, {'parser': '现券'}])
def test_tester_job_cannot_write_to_a_different_domain_than_its_task_key(hub, override):
    code, error = hub.tester_jobs.submit(body(content_type='file', **override), wait=True)
    assert code == 409 and error['error'] == 'PARSE_DOMAIN_CONFLICT'
    assert all(hub.db_store.load_session(domain, SID) is None for domain in (MONEY, 'spot_bond'))
    code, turn = hub.tester_jobs.submit(body(content_type='file', target_parser='auto'), wait=True)
    assert code == 200 and turn['domain'] == MONEY


def test_omitted_account_preserves_scope_and_reset_rebinds(hub):
    hub.parse_message(body())
    msg = body('m2', raw_text='金额改为2000万')
    msg.pop('source_account_id')
    turn = hub.parse_message(msg)
    assert turn['message']['source_account_id'] == 'local-1'
    assert hub.db_store.load_session(MONEY, SID)['state']['inquiries'][0]['fields']['amount_wan'] == 2000
    hub.reset_session(MONEY, SID)
    hub.parse_message(body('m3', source_account_id='local-2', our_party='丁交易员'))
    saved = hub.db_store.load_session(MONEY, SID)
    assert saved['state']['source_account_id'] == 'local-2'
    assert saved['our_party'] == '丁交易员'


def test_raw_insert_failure_rolls_back_business_and_does_not_publish(hub, monkeypatch):
    db = hub.db_store
    sent = []
    hub.mq_publisher.transport = lambda topic, key, payload: sent.append(topic) or True
    insert = db.insert_mq_outbox_record_if_absent

    def reject_raw(record, **kwargs):
        if record['route'] == 'repo_raw_message':
            raise RuntimeError('INJECT_RAW_INSERT')
        return insert(record, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(db, 'insert_mq_outbox_record_if_absent', reject_raw)
        with pytest.raises(RuntimeError, match='INJECT_RAW_INSERT'):
            hub.parse_message(body())
    assert sent == []
    assert db.load_session(MONEY, SID) is None
    assert db.list_mq_outbox_records() == []
    assert hub.get_session_detail(MONEY, SID)['turn_count'] == 0
    turn = hub.parse_message(body())
    assert turn['turn_no'] == 1
    assert db.find_repo_raw_message_outbox(SID, 'm1')['status'] == 'published'
    assert {r['route'] for r in turn['mq_deliveries']} == {'repo_raw_message', 'repo_inquiry'}


def test_raw_is_committed_before_any_transport_and_sent_outside_lock(hub):
    observed = []

    def transport(topic, key, raw):
        record = hub.db_store.find_repo_raw_message_outbox(SID, 'm1')
        observed.append((hub.db_store.session_head(MONEY, SID)[1], bool(record),
                         hub._sessions[MONEY, SID]['lock'].locked(), json.loads(raw)['eventType']))
        return True

    hub.mq_publisher.transport = transport
    hub.parse_message(body())
    assert len(observed) == 2
    assert all(values[:3] == (1, True, False) for values in observed)
    assert sum(values[-1] == 'message.created' for values in observed) == 1


def test_earlier_collection_and_repeat_parse_keep_one_raw_message(hub):
    hub.emit_repo_raw_message_once(body(), session_id=SID, seq_hint=9)
    hub.parse_message(body())
    rows = hub.db_store.list_mq_outbox_records()
    raw = [r for r in rows if r['route'] == 'repo_raw_message']
    assert len(raw) == 1 and raw[0]['turn_no'] == 9


def test_tester_can_retry_same_message_after_verified_raw_rollback(hub, monkeypatch):
    db = hub.db_store
    insert = db.insert_mq_outbox_record_if_absent

    def unavailable(record, **kwargs):
        if record['route'] == 'repo_raw_message':
            raise RuntimeError('INJECT_RAW_INSERT')
        return insert(record, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(db, 'insert_mq_outbox_record_if_absent', unavailable)
        assert hub.tester_jobs.submit(body(), wait=True)[0] == 500
    assert db.session_head(MONEY, SID)[1] == 0
    assert hub.tester_jobs.submit(body(raw_text='新内容'), wait=True)[0] == 409
    assert hub.tester_jobs.submit(body(), wait=True)[0] == 200
    assert hub.tester_jobs.submit(body(), wait=True)[0] == 200
    assert db.session_head(MONEY, SID)[1] == 1
    assert len(db.list_mq_outbox_records(route='repo_raw_message')) == 1
