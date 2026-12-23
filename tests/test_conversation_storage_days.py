"""自造两日私聊，仅验证宿主提供的快照及提交边界。"""

from collections import OrderedDict
import base64
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
import hashlib
import json
from pathlib import Path
import sqlite3
import time
from types import SimpleNamespace

import pytest

from huaxia.context_engine import initial_state
from huaxia.context_store import ContextStore, prepare_store_claim, response_status, scope_key
from huaxia.integrations import SourceAuthRegistry
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.parser_router import ParserMasterRouter
from huaxia.persistence import UnifiedRelationalStore, compute_immutable_message_sha256
from huaxia.session_dispatcher import SessionParallelDispatcher, make_money_market_step_handler
from huaxia.tester_batch import MoneyWorkflowParser
from huaxia.workflow_wire import loads_workflow_object, workflow_state_input


DAY1, DAY2 = '2031-06-15', '2031-06-16'


def msg(mid, day=DAY2, ref=None, **fields):
    message = dict(message_id=mid, source_account_id='account-a', conversation_id='private-b',
                   message_time=day + 'T11:30:00+08:00', sender_id='actor-a', message_direction='sent',
                   conversation_type='single', content_type='text', source_text_complete=True,
                   raw_text='合成输入')
    if ref:
        message['reply_to_message_id'] = ref
    return {**message, **fields}


def advanced(state, message):
    updated = deepcopy(state or initial_state(message))
    updated['version'] += 1
    updated['last_message_id'] = message['message_id']
    updated['seen_message_ids'].append(message['message_id'])
    updated['sources'][message['message_id']] = dict(message)
    return updated


def result(state, message):
    return {'state': advanced(state, message), 'message_id': message['message_id'], 'changes': [],
            'targets_reconciled': True, 'deals_synced': True, 'processing_status': 'ok'}


class ChoiceClient:
    """返回指定的写入日，宿主不应猜测合成输入中的业务意图。"""

    def __init__(self):
        self.calls = []

    def parse(self, message, state, history, *args, **kwargs):
        self.calls.append((deepcopy(state), deepcopy(history)))
        today = deepcopy(state or initial_state(message))
        reference = today.pop('_reference_state', None)
        today.pop('_reference_history', None)
        today.pop('_reference_error', None)
        selected = reference if message['message_id'] == 'correction' else today
        return result(selected, message), {}


@pytest.mark.parametrize('mode', ['batch', 'dispatcher'])
def test_two_days_and_reference_do_not_move_focus(monkeypatch, mode):
    client = ChoiceClient()
    if mode == 'batch':
        monkeypatch.setattr('huaxia.tester_batch.project_money_rows', lambda *a, **kw: [])
        run = MoneyWorkflowParser(client)
    else:
        step = make_money_market_step_handler(dify_client=client)
        state_json = '{}'

        def run(message):
            nonlocal state_json
            _, state_json = step(message, state_json)

    run(msg('old', DAY1))
    run(msg('now'))
    run(msg('separate', ref='old'))
    run(msg('correction', ref='old'))
    run(msg('again'))
    run(msg('check', ref='correction'))
    before, history = client.calls[2]
    assert before['business_date'] == DAY2
    assert before['_reference_state']['last_message_id'] == 'old'
    assert [item['message_id'] for item in history] == ['now']
    assert [item['message_id'] for item in before['_reference_history']] == ['old']
    assert client.calls[3][0]['last_message_id'] == 'separate'
    assert client.calls[4][0]['last_message_id'] == 'separate'
    assert [item['message_id'] for item in client.calls[4][1]] == ['now', 'separate']
    assert client.calls[5][0]['_reference_state']['last_message_id'] == 'correction'


def test_receiver_prepares_two_days_without_leaking_ledger_or_mutating_previous():
    old = advanced({}, msg('old', DAY1))
    old['_repo_mq_ledger'] = {'counters': {'q': 8}}
    today = advanced({}, msg('now'))
    session = {'states_by_date': OrderedDict([(DAY1, old), (DAY2, today)]),
               'histories_by_date': OrderedDict([(DAY1, [msg('old', DAY1)]), (DAY2, [msg('now')])])}
    frozen = deepcopy(session)
    day, state, history = SessionEngineHub._select_money_date_bucket(None, session, msg('new', ref='old'))
    assert day == DAY2 and history == [msg('now')]
    assert state['_reference_state']['business_date'] == DAY1
    assert '_repo_mq_ledger' not in state['_reference_state']
    state['_reference_state']['sources'].clear()
    state['_reference_history'].clear()
    state['sources'].clear()
    assert session == frozen


@pytest.mark.parametrize('variant', ['missing', 'wrong_account', 'wrong_room', 'conflicting_fields',
                                     'bad_source', 'future', 'duplicate', 'blocked', 'group'])
def test_invalid_references_cannot_silently_bind_today(variant):
    old = advanced({}, msg('old', DAY1))
    today = advanced({}, msg('now'))
    message = msg('check', ref='old')
    if variant == 'missing':
        old = {}
    elif variant == 'wrong_account':
        old['source_account_id'] = 'other-account'
    elif variant == 'wrong_room':
        message['reference_conversation_id'] = 'other-room'
    elif variant == 'conflicting_fields':
        message['reference_conversation_id'] = message['conversation_id']
        message['reply_reference'] = {'message_id': 'old', 'conversation_id': 'other-room'}
    elif variant == 'bad_source':
        old['sources']['old']['conversation_id'] = 'other-room'
    elif variant == 'future':
        old['sources']['old']['message_time'] = '2031-06-17T01:00:00+08:00'
    elif variant == 'duplicate':
        today = advanced(today, msg('old'))
    elif variant == 'blocked':
        old['sources']['old']['privacy_filtered'] = True
    elif variant == 'group':
        message['conversation_type'] = 'group'
    session = {'states_by_date': {DAY1: old, DAY2: today}, 'histories_by_date': {}}
    day, state, _ = SessionEngineHub._select_money_date_bucket(None, session, message)
    assert day == DAY2 and state.get('_reference_error')
    assert '_reference_state' not in state


def test_money_rule_rejects_unknown_explicit_setting():
    hub = SimpleNamespace(workflow_source=None, deal_condition_rule='oral_required')
    assert SessionEngineHub._money_deal_rule(hub, {}) == 'oral_required'
    assert SessionEngineHub._money_deal_rule(hub, {'deal_condition_rule': 'confirmed_or_oral'}) == 'confirmed_or_oral'
    for value in ('unknown', 1, False, []):
        with pytest.raises(ValueError, match='DEAL_CONDITION_RULE_INVALID'):
            SessionEngineHub._money_deal_rule(hub, {'deal_condition_rule': value})


def complete(store, message):
    store.ingest([message])
    claim = store.claim()
    assert claim['message'] == message
    store.commit_result(claim, result(claim['state'], message), 0.01)


def test_store_claims_current_and_reference_rejects_stale_dual_snapshot(tmp_path):
    store = ContextStore(tmp_path / 'days.sqlite')
    try:
        old = msg('old', DAY1)
        now = msg('now')
        complete(store, old)
        complete(store, now)
        correction = msg('correction', ref='old')
        store.ingest([correction])
        claim = store.claim()
        assert claim['scope_key'] == scope_key(now)
        assert claim['state']['business_date'] == DAY2
        assert claim['state']['_reference_state']['business_date'] == DAY1
        response = result(claim['state']['_reference_state'], correction)
        with store.db:
            store.db.execute('UPDATE conversations SET version=version+1 WHERE scope_key=?', (scope_key(old),))
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, response, 0.01)
        assert store.stats()['runs'] == 2
    finally:
        store.close()


def test_store_orders_by_event_time_and_serializes_across_dates(tmp_path):
    store = ContextStore(tmp_path / 'private.sqlite')
    try:
        store.ingest([msg('now'), msg('old', DAY1), msg('peer', conversation_id='private-c')])
        first = store.claim()
        assert first['message']['message_id'] == 'old'
        assert store.claim()['message']['message_id'] == 'peer'
        assert store.claim() is None
    finally:
        store.close()


def test_store_preserves_each_day_after_restart_and_rejects_changed_reference(tmp_path):
    path = tmp_path / 'recover.sqlite'
    store = ContextStore(path)
    old, now = msg('old', DAY1), msg('now')
    try:
        complete(store, old)
        complete(store, now)
        for mid, target in [('separate', DAY2), ('correction', DAY1)]:
            message = msg(mid, ref='old')
            store.ingest([message])
            claim = store.claim()
            assert claim['state']['business_date'] == DAY2
            client = ChoiceClient()
            output, _ = client.parse(message, claim['state'], claim['history'])
            assert output['state']['business_date'] == target
            store.commit_result(claim, output, 0.01)
        assert store.ingest([message]) == 0
        with pytest.raises(ValueError, match='MESSAGE_ID_CONTENT_CONFLICT'):
            store.ingest([{**message, 'reply_to_message_id': 'now'}])
    finally:
        store.close()
    store = ContextStore(path)
    try:
        by_day = {entry['state']['business_date']: entry['state'] for entry in store.states()}
        assert by_day[DAY2]['seen_message_ids'] == ['now', 'separate']
        assert by_day[DAY1]['seen_message_ids'] == ['old', 'correction']
        store.ingest([msg('check', ref='correction')])
        claim = store.claim()
        assert claim['state']['_reference_state']['last_message_id'] == 'correction'
        assert [h['message_id'] for h in claim['history']] == ['now', 'separate']
        assert [h['message_id'] for h in claim['state']['_reference_history']] == ['old', 'correction']
    finally:
        store.close()


class LocalSql:
    """执行内网存储的读写分支。SQLite 替代驱动不验证 MySQL 方言和真实行锁。"""

    def __init__(self):
        self.db = sqlite3.connect(':memory:')
        self.db.row_factory = lambda cursor, row: dict(zip([c[0] for c in cursor.description], row))
        self.db.create_function('UTC_TIMESTAMP', 1, lambda _: time.time())
        self.db.create_function('UNHEX', 1, bytes.fromhex)
        self.db.create_function('SHA2', 2, lambda value, bits: hashlib.sha256(value.encode()).hexdigest())
        self.db.executescript('''
            CREATE TABLE hx_conversations(scope_key TEXT PRIMARY KEY, version INT, state_json TEXT,
                updated_at REAL, lease_id TEXT, lease_until REAL);
            CREATE TABLE hx_messages(message_key BLOB PRIMARY KEY, message_id TEXT, scope_key TEXT,
                occurred_at TEXT, source_sequence INT, received_at REAL, raw_json TEXT,
                original_images_json TEXT, source_complete INT, status TEXT DEFAULT 'pending',
                parsed_json TEXT, privacy_filtered INT DEFAULT 0, attempts INT DEFAULT 0, error TEXT);
            CREATE TABLE hx_runs(run_key BLOB PRIMARY KEY, run_id TEXT, scope_key TEXT, message_key BLOB,
                message_id TEXT, finished_at REAL, elapsed_seconds REAL, result_json TEXT);
            CREATE TABLE hx_revisions(scope_key TEXT,inquiry_key BLOB,inquiry_id TEXT,version INT,
                message_key BLOB,message_id TEXT,revision_json TEXT);
            CREATE TABLE hx_result_outbox(delivery_id TEXT PRIMARY KEY, message_id TEXT,
                payload_json TEXT, status TEXT, available_at REAL, created_at REAL, attempts INT DEFAULT 0, lease_id TEXT);
        ''')

    def begin(self):
        self.db.execute('BEGIN')

    def commit(self):
        self.db.commit()

    def rollback(self):
        self.db.rollback()

    @contextmanager
    def cursor(self):
        self.cur = self.db.cursor()
        try:
            yield self
        finally:
            self.cur.close()

    def execute(self, sql, params=()):
        sql = sql.replace(' FOR UPDATE SKIP LOCKED', '').replace(' FOR UPDATE', '')
        sql = sql.replace('ON DUPLICATE KEY UPDATE scope_key=scope_key', 'ON CONFLICT DO NOTHING')
        sql = sql.replace('TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6))', '(?+UTC_TIMESTAMP(6))')
        values = [v.isoformat() if isinstance(v, datetime) else v for v in params]
        self.cur.execute(sql.replace('%s', '?'), values)
        return self.cur.rowcount

    def fetchone(self):
        return self.cur.fetchone()

    def fetchall(self):
        return self.cur.fetchall()


def test_intranet_claim_and_atomic_outbox(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'deploy' / 'intranet'))
    from runtime.mysql_store import MySQLStore
    driver = LocalSql()
    store = MySQLStore(driver, skip_locked=True)
    client = ChoiceClient()
    try:
        old, now = msg('old', DAY1), msg('now')
        assert store.ingest([now, old]) == 2
        for expected in [old, now, msg('separate', ref='old'), msg('correction', ref='old')]:
            if expected['message_id'] not in ('old', 'now'):
                assert store.ingest([expected]) == 1
            claim = store.claim()
            assert claim['message']['message_id'] == expected['message_id']
            assert store.claim() is None
            assert claim['state']['business_date'] == expected['message_time'][:10]
            output, _ = client.parse(expected, claim['state'], claim['history'])
            store.commit_result(claim, output, 0.01)
        assert driver.db.execute('SELECT count(*) AS n FROM hx_result_outbox').fetchone()['n'] == 4
        for mid, target in [('correction', old), ('separate', now)]:
            row = driver.db.execute('SELECT scope_key FROM hx_runs WHERE message_id=?', (mid,)).fetchone()
            assert row['scope_key'] == scope_key(target)
        store.ingest([msg('late', ref='old')])
        claim = store.claim()
        output, _ = client.parse(claim['message'], claim['state'], claim['history'])
        with driver.db:
            driver.db.execute('UPDATE hx_conversations SET version=version+1 WHERE scope_key=?', (scope_key(old),))
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, output, 0.01)
        assert driver.db.execute('SELECT count(*) AS n FROM hx_result_outbox').fetchone()['n'] == 4
    finally:
        driver.db.close()


@pytest.fixture
def replay_hub(monkeypatch, tmp_path):
    monkeypatch.setattr(SessionEngineHub, '_rebuild_workflow_runtimes', lambda self: None)
    client = ChoiceClient()
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'replay.sqlite')
    hub = SessionEngineHub(
        tester_sandbox=True, tester_settings_snapshot={}, replay_mode=True, media_store=SimpleNamespace(),
        es_service=SimpleNamespace(), ws_hub=SimpleNamespace(stop=lambda: None), mq_publisher=SimpleNamespace(),
        source_auth=SourceAuthRegistry(), parser_router=ParserMasterRouter(), kafka_bootstrap_servers='',
        db_store=store, max_turns_per_session=8, llm_enabled=True,
    )
    hub._dify_clients['money_market'] = client
    hub._dsl_executors['money_market'] = None
    try:
        yield hub, client
    finally:
        hub.close()


def inbound(mid, *args, **kwargs):
    return {**msg(mid, *args, **kwargs), 'domain': 'money_market', 'session_id': 'pair-ab'}


def test_receiver_replay_is_idempotent_across_dates_and_after_turn_eviction(replay_hub):
    hub, client = replay_hub
    hub.parse_message(inbound('old', DAY1))
    hub.parse_message(inbound('now'))
    payload = inbound('separate', ref='old', target_ordinal=2)
    original = hub.parse_message(payload)
    assert hub.parse_message(payload)['turn_no'] == original['turn_no']
    assert len(client.calls) == 3
    for change in [{'reply_to_message_id': 'now'}, {'target_ordinal': 1}, {'sender_id': 'other'}]:
        with pytest.raises(ValueError, match='MESSAGE_ID_CONTENT_CONFLICT'):
            hub.parse_message({**payload, **change})
    for i in range(9):
        hub.parse_message(inbound('extra-' + str(i)))
    assert hub.parse_message(payload)['turn_no'] == original['turn_no']
    assert len(client.calls) == 12
    assert hub.db_store.session_head('money_market', 'pair-ab') == ('', 12)


def test_receiver_preserves_day_ledger_and_primary_session_state(replay_hub):
    hub, client = replay_hub
    for mid, day in [('old', DAY1), ('now', DAY2)]:
        hub.parse_message(inbound(mid, day))
        live = hub._sessions['money_market', 'pair-ab']
        live['states_by_date'][day]['_repo_mq_ledger'] = {'id_date': day}
    hub.parse_message(inbound('correction', ref='old'))
    assert '_repo_mq_ledger' not in client.calls[-1][0]
    assert '_repo_mq_ledger' not in client.calls[-1][0]['_reference_state']
    saved = hub.db_store.load_session('money_market', 'pair-ab')
    assert saved['state']['business_date'] == DAY2
    assert saved['state']['last_message_id'] == 'now'
    for day in (DAY1, DAY2):
        assert saved['states_by_date'][day]['_repo_mq_ledger'] == {'id_date': day}
    assert saved['states_by_date'][DAY1]['last_message_id'] == 'correction'


def test_optional_immutable_reference_fields():
    base = msg('attempt', ref='origin')
    for extra in [{'target_ordinal': 2}, {'target_quote_id': 'q2'}, {'reference_source_account_id': 'wrong'},
                  {'reference_conversation_id': 'wrong'}, {'reply_snapshot': {'message_id': 'another'}},
                  {'source_sequence': 5}, {'counterparty_id': 'other'}]:
        assert compute_immutable_message_sha256(base) != compute_immutable_message_sha256({**base, **extra})


def test_receiver_repo_parser_alone_gets_original_host_ledger(replay_hub):
    hub, client = replay_hub
    hub.parse_message(inbound('old', DAY1))
    live = hub._sessions['money_market', 'pair-ab']
    live['states_by_date'][DAY1]['_repo_mq_ledger'] = {'id_date': DAY1}
    hub.parse_message(inbound('now'))
    live['states_by_date'][DAY2]['_repo_mq_ledger'] = {'id_date': DAY2}
    captured = {}

    def parse(message, before, history, **kw):
        captured.update(deepcopy(before))
        selected = before['_reference_state']
        return SimpleNamespace(result={'message_id': message['message_id'], 'processing_status': 'ok'},
                               state=advanced(selected, message), parser_trace={}, review_flags=[],
                               mq_messages=[], es_resolved={}, business_rows=[])

    hub.repo_engine_driver = 'repo_parser'
    hub.repo_parser_driver = SimpleNamespace(parse=parse)
    hub.parse_message(inbound('correction', ref='old'))
    assert captured['_repo_mq_ledger'] == {'id_date': DAY2}
    assert captured['_reference_state']['_repo_mq_ledger'] == {'id_date': DAY1}
    assert len(client.calls) == 2


def test_receiver_and_local_workflow_choose_exact_bucket(replay_hub):
    from huaxia.context_workflow import prepare_context
    hub, client = replay_hub

    def parse(message, state, history, **kwargs):
        output = prepare_context(json.dumps(message), workflow_state_input(state), json.dumps(history))
        assert output['fast'] == 'yes'
        res = loads_workflow_object(output['result_json'], 'result')
        res['state'] = loads_workflow_object(output['state_json'], 'state')
        return res, {'workflow_id': 'local-source'}

    client.parse = parse
    hub.parse_message(inbound('old', DAY1, raw_text='出7D 2600万 1.59'))
    hub.parse_message(inbound('now', DAY2, raw_text='出14D 4100万 1.61'))
    hub.parse_message(inbound('separate', ref='old', raw_text='另出隔夜 7500万 1.42'))
    live = hub._sessions['money_market', 'pair-ab']
    states = live['states_by_date']
    assert len(states[DAY1]['quotes']) == 1 and len(states[DAY2]['quotes']) == 2
    frozen = deepcopy(states[DAY2])
    turn = hub.parse_message(inbound('correction', ref='old', raw_text='金额改为3200万'))
    assert turn['engine_result']['processing_status'] == 'ok'
    assert live['states_by_date'][DAY2] == frozen
    previous = live['states_by_date'][DAY1]
    assert previous['quotes'][0]['fields']['amount_wan'] == 3200
    rejected = hub.parse_message(inbound('unknown', ref='absent', raw_text='金额改为3600万'))
    assert rejected['engine_result']['processing_status'] == 'needs_clarification'
    assert live['states_by_date'][DAY2]['quotes'] == frozen['quotes']
    assert live['states_by_date'][DAY1] == previous


def test_queue_same_second_same_sequence_preserves_original_row_order(tmp_path):
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'sequence.sqlite')
    try:
        entries = [dict(message_id=mid, immutable_sha256=mid, domain='money_market', session_id='pair-ab',
                        occurred_at_ms=100, source_sequence=0, dispatch_payload=inbound(mid))
                   for mid in ('z-first', 'a-second')]
        store.precheck_or_enqueue_qidian_batch(source_id='source', batch_id='batch', payload_sha256='digest',
                                                status_meta={}, observed_iso='2031-06-15T00:00:00Z',
                                                msg_entries=entries, ingest_mode='async')
        first = store.claim_next_queued_qidian_message()
        assert first['message_id'] == 'z-first'
        assert store.finish_queued_qidian_message(first)
        assert store.claim_next_queued_qidian_message()['message_id'] == 'a-second'
    finally:
        store.close()


def test_legacy_dispatcher_allows_undated_adapter_without_cross_day_access():
    calls = []

    def parse(message, state, history, *args, **kwargs):
        calls.append((state, history))
        return {'message_id': message['message_id'], 'state': {'count': len(history) + 1}}, {}

    step = make_money_market_step_handler(dify_client=SimpleNamespace(parse=parse), max_history_sessions=2)
    before = '{}'
    for mid in ('first', 'next'):
        _, before = step({'message_id': mid, 'session_id': 'session', 'raw_text': '模拟'}, before)
    assert calls[-1][0]['count'] == 1
    assert [h['message_id'] for h in calls[-1][1]] == ['first']
    step.evict_session('session')
    assert not step._money_histories
    with pytest.raises(ValueError):
        step({'message_id': 'missing', 'session_id': 'session', 'reply_to_message_id': 'first'}, '{}')


def test_receiver_checks_snapshot_identity_before_loading_reference(replay_hub):
    hub, client = replay_hub
    hub.parse_message(inbound('old', DAY1))
    hub.parse_message(inbound('separate', ref='old',
                              reply_snapshot={'message_id': 'old', 'source_account_id': 'other'}))
    state = client.calls[-1][0]
    assert '_reference_state' not in state
    assert state['_reference_error'] == 'REFERENCE_SCOPE_MISMATCH'


@pytest.mark.parametrize('ordered', [False, True])
def test_im_admission_passes_rule_and_refuses_invalid_before_queue(replay_hub, ordered):
    hub, _ = replay_hub
    hub.im_reorder_window_ms = 0
    hub.emit_repo_raw_message_once = lambda *args, **kwargs: []
    event = dict(domain='money_market', message_id='first', message_type='private', post_type='message',
                 self_id='901', user_id='902', message='合成输入', time=1939354400,
                 deal_condition_rule='oral_required')
    bad = {**event, 'message_id': 'second', 'deal_condition_rule': 'unknown'}
    if ordered:
        assert hub.receive_im_event({**event, 'message_seq': 1})['accepted']
        first = hub.db_store.claim_next_queued_qidian_message()
        assert first['dispatch_payload']['deal_condition_rule'] == 'oral_required'
        with pytest.raises(ValueError, match='DEAL_CONDITION_RULE_INVALID'):
            hub.receive_im_event({**bad, 'message_seq': 2})
    else:
        code, ack = hub.receive_collector_raw_message(event)
        assert code == 200
        assert ack['turn']['message']['deal_condition_rule'] == 'oral_required'
        code, response = hub.receive_collector_raw_message(bad)
        assert (code, response.get('error')) == (422, 'DEAL_CONDITION_RULE_INVALID')


def test_cli_does_not_select_day_or_lose_reference_fields():
    from scripts.run_money_batch import _case_input, _core_message, _scope
    old = msg('old', DAY1)
    now = msg('now')
    source = msg('check', ref='old', target_ordinal=2, target_quote_id='quote-x',
                 reply_snapshot={'message_id': 'old'}, reference_source_account_id='account-a')
    current = _core_message(source)
    assert current == source
    states = {_scope(item): advanced({}, item) for item in (old, now)}
    histories = {_scope(item): [item] for item in (old, now)}
    day, state, history = _case_input(current, states, histories)
    assert day == DAY2 and history == [now]
    assert state['_reference_state'] == states[_scope(old)]
    with pytest.raises(ValueError, match='DEAL_CONDITION_RULE_INVALID'):
        _core_message({**source, 'deal_condition_rule': 'unknown'})


def test_collateral_reference_fields_are_forwarded_and_immutable():
    from scripts.run_money_batch import _core_message
    message = inbound('verdict', ref='request', target_record_id='list-A', collateral_record_id='list-A',
                      list_revision=3, historical_reference_id='untrusted')
    _, _, normalized = SessionEngineHub.normalize_inbound_message(None, message)
    cli = _core_message(message)
    assert 'historical_reference_id' not in cli and 'historical_reference_id' not in normalized
    for key in ('target_record_id', 'collateral_record_id', 'list_revision'):
        assert normalized[key] == cli[key] == message[key]
        assert compute_immutable_message_sha256(normalized) != compute_immutable_message_sha256(
            {k: v for k, v in normalized.items() if k != key})
    with pytest.raises(ValueError, match='MONEY_REFERENCE_INVALID'):
        SessionEngineHub.normalize_inbound_message(None, {**message, 'collateral_record_id': 'list-B'})
    with pytest.raises(ValueError, match='MONEY_REFERENCE_INVALID'):
        SessionEngineHub.normalize_inbound_message(None, {**message, 'list_revision': False})


def test_trusted_same_day_history_does_not_require_a_second_message_read():
    old = msg('same', source_sequence=1)
    later = msg('next', ref='same', source_sequence=2)
    claim = {'message': later, 'state': initial_state(later), 'history': [old], 'scope_key': scope_key(later)}

    def unexpected_read(*args):
        pytest.fail('same-day source was already validated in the history query')

    received = prepare_store_claim(claim, unexpected_read, unexpected_read)
    assert received['state'] == initial_state(later)
    assert received['history'] == [old]


def test_wrong_party_history_cannot_authorize_reference():
    later = msg('next', ref='old')
    claim = {'message': later, 'state': initial_state(later), 'history': [msg('old', source_account_id='different')],
             'scope_key': scope_key(later)}
    received = prepare_store_claim(claim, lambda _: None, lambda _: [])
    assert received['state'].get('_reference_error')
    assert not received['history']


@pytest.mark.parametrize('backend', ['sqlite', 'intranet'])
def test_reference_withdrawn_during_parse_does_not_commit(tmp_path, monkeypatch, backend):
    if backend == 'sqlite':
        store = ContextStore(tmp_path / 'quality.sqlite')
    else:
        monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'deploy' / 'intranet'))
        from runtime.mysql_store import MySQLStore
        store = MySQLStore(LocalSql(), skip_locked=True)
    try:
        old = msg('old', DAY1)
        complete(store, old)
        complete(store, msg('now'))
        correction = msg('correction', ref='old')
        store.ingest([correction])
        claim = store.claim()
        output = result(claim['state']['_reference_state'], correction)
        if backend == 'sqlite':
            store.ingest([{**old, 'source_text_complete': False}])
        else:
            with store.db.db:
                store.db.db.execute('UPDATE hx_messages SET source_complete=0 WHERE message_id=?', ('old',))
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, output, 0.01)
    finally:
        if backend == 'sqlite':
            store.close()
        else:
            store.db.db.close()


def test_outbox_does_not_overtake_previous_day_in_same_private_session(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'deploy' / 'intranet'))
    from runtime.mysql_store import MySQLStore
    from runtime.outbox import claim_delivery
    store = MySQLStore(LocalSql(), skip_locked=True)
    try:
        complete(store, msg('old', DAY1))
        complete(store, msg('now'))
        complete(store, msg('independent', conversation_id='different'))
        with store.db.db:
            store.db.db.execute('UPDATE hx_result_outbox SET available_at=? WHERE message_id=?',
                                (time.time() + 300, 'old'))
        item = claim_delivery(store, 60)
        assert json.loads(item['payload_json'])['message_id'] == 'independent'
        assert claim_delivery(store, 60) is None
    finally:
        store.db.db.close()


def test_legacy_lease_does_not_require_a_second_message_timestamp(tmp_path):
    body = msg('lease')
    envelope = {k: body[k] for k in ('message_id', 'conversation_id', 'source_account_id')}
    claim = {'scope_key': scope_key(body), 'message': envelope, 'state': initial_state(body),
             'version': 0, 'history': []}
    assert prepare_store_claim(claim, None, None) == claim
    assert response_status(claim, result(claim['state'], body)) == 'processed'
    store = ContextStore(tmp_path / 'missing-time.sqlite')
    try:
        with pytest.raises(ValueError, match='MESSAGE_TIME_REQUIRED'):
            store.ingest([{k: v for k, v in body.items() if k != 'message_time'}])
    finally:
        store.close()


def test_sqlite_immediately_reclaimable_lease_still_uses_owner_cas(tmp_path):
    store = ContextStore(tmp_path / 'lease.sqlite')
    try:
        original = msg('claim')
        store.ingest([original])
        old = store.claim(lease_seconds=0)
        new = store.claim(lease_seconds=0)
        assert old['lease_id'] != new['lease_id']
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(old, result(old['state'], original), .01)
        store.commit_result(new, result(new['state'], original), .01)
        assert store.stats()['runs'] == 1
    finally:
        store.close()


def test_external_lease_deadline_change_still_blocks_stale_response(tmp_path):
    store = ContextStore(tmp_path / 'expiry.sqlite')
    try:
        original = msg('expiry')
        store.ingest([original])
        claim = store.claim(lease_seconds=180)
        with store.db:
            store.db.execute('UPDATE conversations SET lease_until=? WHERE scope_key=?',
                             (time.time()-1,claim['scope_key']))
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, result(claim['state'], original), .01)
        assert store.stats()['runs'] == 0
    finally:
        store.close()


def test_dispatcher_retries_same_historical_edit_after_commit_failure():
    rejected = []
    handler = make_money_market_step_handler()
    failed = False

    def persist(item):
        nonlocal failed
        if item['message_id'] == 'correction' and not failed:
            failed = True
            rejected.append(item['state_json'])
            raise RuntimeError('SYNTHETIC_WRITE_FAILURE')

    with SessionParallelDispatcher(handler, max_workers=1, on_step_done=persist) as dispatcher:
        dispatcher.submit(msg('old', DAY1, raw_text='出7D 11000万 1.37')).result()
        current = dispatcher.submit(msg('now', DAY2, raw_text='出14D 26000万 1.39')).result()
        frozen = deepcopy(handler._money_histories)
        edit = msg('correction', ref='old', raw_text='金额改为15000万')
        with pytest.raises(RuntimeError, match='SYNTHETIC_WRITE_FAILURE'):
            dispatcher.submit(edit).result()
        assert dispatcher.get_session_state(current['session_key']) == current['state_json']
        assert handler._money_histories == frozen
        retried = dispatcher.submit(edit).result()
        restored = json.loads(retried['state_json'])
        assert restored == json.loads(rejected[0])
        assert restored['business_date'] == DAY1
        assert restored['quotes'][0]['fields']['amount_wan'] == 15000
        assert restored['version'] == 2


@pytest.mark.parametrize('location', ['state', 'source', 'snapshot', 'nested', 'top'])
def test_explicit_peer_conflict_cannot_open_previous_day(location):
    old = advanced({}, msg('old', DAY1))
    request = msg('edit', ref='old', counterparty_id='peer-c')
    if location == 'state':
        old['counterparty_id'] = 'peer-b'
    elif location == 'source':
        old['sources']['old']['counterparty_id'] = 'peer-b'
    elif location == 'snapshot':
        request['reply_snapshot'] = {'message_id': 'old', 'counterparty_id': 'peer-b'}
    elif location == 'nested':
        request['reply_reference'] = {'message_id': 'old', 'counterparty_id': 'peer-b'}
    else:
        request['reference_counterparty_id'] = 'peer-b'
    sess = {'states_by_date': {DAY1: old}, 'histories_by_date': {}}
    _, before, _ = SessionEngineHub._select_money_date_bucket(None, sess, request)
    assert before.get('_reference_error')
    assert '_reference_state' not in before


def test_store_does_not_expose_other_peer_when_room_and_own_account_match(tmp_path):
    store = ContextStore(tmp_path / 'peers.sqlite')
    try:
        complete(store, msg('old', DAY1, counterparty_id='peer-b'))
        store.ingest([msg('cross', ref='old', counterparty_id='peer-c')])
        claim = store.claim()
        assert claim['state'].get('_reference_error')
        assert '_reference_state' not in claim['state']
    finally:
        store.close()


@pytest.mark.parametrize('detail', [
    {'status': 'ambiguous'}, {'target_quote_id': 'different'}, {'target_ordinal': 2},
    {'text': '合成错误快照'}, {'source_raw_text': '合成错误快照'},
])
def test_snapshot_evidence_is_preserved_and_cannot_override_origin(detail):
    from huaxia.repo_parser.targets import _reference_ids
    payload = inbound('correction', ref='old', target_quote_id='original', target_ordinal=1,
                      reply_snapshot={'message_id': 'old', **detail})
    _, _, normalized = SessionEngineHub.normalize_inbound_message(None, payload)
    for key, value in detail.items():
        assert normalized['reply_snapshot'].get(key) == value
    _, problem = _reference_ids(normalized, advanced({}, msg('old', DAY1)))
    assert problem


@pytest.mark.parametrize('change', [
    {'content_type': 'mixed'}, {'content_type': 'file'}, {'source_text_complete': False},
    {'original_images': [{'sha256': 'a'*64, 'status': 'missing_original'}]},
    {'attachments': [{'type': 'image', 'file_id': 'img-1', 'sha256': 'a'*64}]},
])
def test_v2_digest_accounts_for_media_and_completeness(change):
    original = msg('immutable')
    assert compute_immutable_message_sha256(original) != compute_immutable_message_sha256({**original, **change})


def test_sqlite_same_day_reference_must_still_be_complete_at_commit(tmp_path):
    store = ContextStore(tmp_path / 'day-quality.sqlite')
    try:
        origin = msg('old', source_sequence=1)
        complete(store, origin)
        reply = msg('edit', ref='old', source_sequence=2)
        store.ingest([reply])
        claim = store.claim()
        assert store.ingest([{**origin, 'source_text_complete': False}]) == 0
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, result(claim['state'], reply), .01)
        assert store.stats()['runs'] == 1
        assert store.claim()['state'].get('_reference_error')
    finally:
        store.close()


@pytest.mark.parametrize('mode', ['batch', 'dispatcher'])
def test_cross_day_replay_cannot_change_reference_or_create_a_second_record(monkeypatch, mode):
    client = ChoiceClient()
    if mode == 'batch':
        monkeypatch.setattr('huaxia.tester_batch.project_money_rows', lambda *a, **kw: [])
        run = MoneyWorkflowParser(client)
    else:
        step = make_money_market_step_handler(dify_client=client)
        state_json = '{}'

        def run(message):
            nonlocal state_json
            res, state_json = step(message, state_json)
            return res

    run(msg('old', DAY1))
    run(msg('now', DAY2))
    correction = msg('correction', ref='old', raw_text='金额改为15000万')
    accepted = run(correction)
    run(msg('later', DAY2))
    assert run(correction) == accepted
    for mutation in ({'reply_to_message_id': 'now'}, {'raw_text': '出3D 1000万 1.45'}):
        with pytest.raises(ValueError, match='MESSAGE_ID_CONTENT_CONFLICT'):
            run({**correction, **mutation})
    assert len(client.calls) == 4
    run(msg('read', DAY2, ref='old'))
    assert client.calls[-1][0]['last_message_id'] == 'later'
    assert client.calls[-1][0]['_reference_state']['last_message_id'] == 'correction'


def original_image(payload):
    return {'status': 'available', 'sha256': hashlib.sha256(payload).hexdigest(),
            'size_bytes': len(payload), 'data_base64': base64.b64encode(payload).decode()}


def test_image_replay_checks_content_while_preserving_original_turn(replay_hub):
    hub, client = replay_hub
    first = inbound('img-1', content_type='mixed', original_images=[original_image(b'first')])
    changed = {**first, 'original_images': [original_image(b'other')]}
    assert hub.parse_message(first)['turn_no'] == 1
    for cold in (False, True):
        if cold:
            hub._sessions.clear()
        assert hub.parse_message(first)['turn_no'] == 1
        with pytest.raises(ValueError, match='MESSAGE_ID_CONTENT_CONFLICT'):
            hub.parse_message(changed)
    assert len(client.calls) == 1
    assert hub.db_store.session_head('money_market', 'pair-ab') == ('', 1)


def test_qidian_legacy_digest_upgrade_never_requeues_or_accepts_new_media(replay_hub):
    hub, client = replay_hub
    hub.emit_repo_raw_message_once = lambda *args, **kwargs: []
    message = msg('old-inbox', source_sequence=3)
    body = dict(protocol='huaxia.qidian.v1', source_id='test-source', domain='money_market',
                status=dict(client_running=True, logged_in=True, online=True, capture_status='ready',
                            account_id='account-a', observed_at='2031-06-15T00:00:00Z'))

    def receive(number, **changed):
        request = {**body, 'batch_id': f'{number:032x}', 'messages': [{**message, **changed}]}
        return hub.receive_qidian_batch(request, ingest_mode='async')

    assert receive(1)[1]['queued_messages'] == 1
    old = {key: message.get(key) for key in ('message_id', 'conversation_id', 'source_account_id', 'sender_id',
           'message_direction', 'message_time', 'raw_text', 'reply_to_message_id', 'reply_reference')}
    legacy = hashlib.sha256(json.dumps(old, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    with hub.db_store._driver.transaction(write=True) as cursor:
        cursor.execute("UPDATE hx_qidian_messages SET immutable_sha256=? WHERE message_id=?", (legacy, message['message_id']))
    hub._qidian_messages.clear()
    assert receive(2, content_type='mixed')[0] == 409
    assert receive(3)[1]['queued_messages'] == 0
    assert receive(4, content_type='image', original_images=[original_image(b'edited')])[0] == 409
    assert not client.calls
    with hub.db_store._driver.transaction(write=False) as cursor:
        cursor.execute("SELECT immutable_sha256 FROM hx_qidian_messages WHERE message_id=?", (message['message_id'],))
        assert cursor.fetchone()['immutable_sha256'] == compute_immutable_message_sha256(message)


def test_receiver_rejects_foreign_response_before_storage(replay_hub):
    hub, client = replay_hub
    payload = inbound('invalid')
    real = client.parse

    def wrong_account(*args, **kwargs):
        response, proof = real(*args, **kwargs)
        response['state']['source_account_id'] = 'foreign'
        return response, proof

    client.parse = wrong_account
    with pytest.raises(ValueError, match='RESPONSE_SCOPE_MISMATCH'):
        hub.parse_message(payload)
    assert hub.db_store.session_head('money_market', 'pair-ab') == ('', 0)


def test_dispatcher_duplicate_does_not_repeat_persistence_callback():
    client = ChoiceClient()
    committed = []
    handler = make_money_market_step_handler(dify_client=client)
    with SessionParallelDispatcher(handler, max_workers=1, on_step_done=committed.append) as dispatcher:
        for message in [msg('old', DAY1), msg('now'), msg('edit', ref='old'), msg('edit', ref='old')]:
            dispatcher.submit(message).result()
    assert [item['message_id'] for item in committed] == ['old', 'now', 'edit']


def test_failed_turn_retains_only_safe_audit_position_and_is_not_a_reference(tmp_path):
    store = ContextStore(tmp_path / 'audit.sqlite')
    try:
        first = msg('failed', source_sequence=1, reply_snapshot={'message_id': 'first'},
                    raw_text='自造尚未完成安全校验的内容')
        store.ingest([first, msg('next', ref='failed', source_sequence=2)])
        store.fail(store.claim(), 'SYNTHETIC_FAILURE', retry=False)
        claim = store.claim()
        assert [item['message_id'] for item in claim['history']] == ['failed']
        assert claim['history'][0]['source_text_complete'] is False and claim['history'][0]['raw_text'] == ''
        assert 'reply_snapshot' not in claim['history'][0]
        assert 'original_images' not in claim['history'][0]
        assert 'failed' not in claim['state']['sources']
        assert claim['state']['_reference_error'] == 'REFERENCE_UNRESOLVED'
    finally:
        store.close()


def test_legacy_cli_explicit_day_lookup_for_undated_state_only():
    from scripts.run_money_batch import _case_input, _scope
    old, now = msg('old', DAY1), msg('now')
    states = {_scope(old): {'cursor': 'older'}, _scope(now): {'cursor': 'current'}}
    histories = {_scope(old): [old], _scope(now): [now]}
    expected = (DAY1, states[_scope(old)], [old])
    assert _case_input(msg('edit', ref='old'), states, histories) == expected
    assert _case_input(msg('edit'), states, histories)[1] == states[_scope(now)]
    _, mismatch, _ = _case_input(msg('edit', ref='old', reference_source_account_id='different'), states, histories)
    assert mismatch.get('_reference_error')


def test_only_archived_collateral_link_still_checks_previous_peer():
    state = initial_state(msg('old', DAY1))
    state['collateral_records'] = [{'record_id': 'list-X', 'source_message_ids': ['old'],
                                    'counterparty_id': 'peer-b'}]
    session = {'states_by_date': {DAY1: state}, 'histories_by_date': {}}
    _, before, _ = SessionEngineHub._select_money_date_bucket(
        None, session, msg('answer', ref='old', counterparty_id='peer-c'))
    assert before.get('_reference_error')
    assert '_reference_state' not in before


def test_processed_legacy_qidian_media_retry_uses_stored_evidence(replay_hub):
    hub, client = replay_hub
    hub.emit_repo_raw_message_once = lambda *args, **kwargs: []
    source = msg('legacy-processed', original_images=[original_image(b'old-photo')], content_type='mixed',
                 source_sequence=5)

    def receive(n, message):
        return hub.receive_qidian_batch(dict(
            protocol='huaxia.qidian.v1', source_id='test-source', domain='money_market', batch_id=f'{n:032x}',
            status=dict(client_running=True, logged_in=True, online=True, capture_status='ready',
                        account_id='account-a', observed_at='2031-06-15T00:00:00Z'),
            messages=[message]), ingest_mode='sync')[0]

    assert receive(1, source) == 200
    base = {key: source.get(key) for key in ('message_id', 'conversation_id', 'source_account_id', 'sender_id',
            'message_direction', 'message_time', 'raw_text', 'reply_to_message_id', 'reply_reference')}
    legacy = hashlib.sha256(json.dumps(base, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
    with hub.db_store._driver.transaction(write=True) as cursor:
        cursor.execute('UPDATE hx_qidian_messages SET immutable_sha256=? WHERE message_id=?',
                       (legacy, source['message_id']))
    hub._qidian_messages.clear()
    hub._sessions.clear()
    assert receive(2, {**source, 'original_images': [original_image(b'new-photo')]}) == 409
    assert receive(3, source) == 200
    assert len(client.calls) == 1


@pytest.fixture(params=['sqlite', 'intranet'])
def private_queue(request, tmp_path, monkeypatch):
    if request.param == 'sqlite':
        store = ContextStore(tmp_path / 'daily-peers.sqlite')
        db = store.db
        prefix = ''
    else:
        monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[1] / 'deploy' / 'intranet'))
        from runtime.mysql_store import MySQLStore
        store = MySQLStore(LocalSql(), skip_locked=True)
        db = store.db.db
        prefix = 'hx_'
    try:
        yield store, db, prefix
    finally:
        db.close()


def _apply_source_turn(store, claim):
    from huaxia.context_workflow import prepare_context
    output = prepare_context(json.dumps(claim['message']), workflow_state_input(claim['state']),
                             json.dumps(claim['history']))
    assert output.get('fast') == 'yes'
    response = loads_workflow_object(output['result_json'], 'result')
    response['state'] = loads_workflow_object(output['state_json'], 'state')
    store.commit_result(claim, response, .01)
    return response


@pytest.mark.parametrize('existing_today', [False, True])
def test_three_day_peer_conflict_is_terminal_without_poisoning_queue(private_queue, existing_today):
    store, db, prefix = private_queue
    days = ['2031-06-15', '2031-06-16', '2031-06-17']
    for index, day in enumerate(days[:3 if existing_today else 2], 1):
        store.ingest([msg(f'list-{index}', day, source_sequence=index, counterparty_id='party-B',
                          raw_text=f'验券 240001.IB {500+500*index}万')])
        item = _apply_source_turn(store, store.claim())
        assert item['state']['counterparty_id'] == 'party-B'
        assert len(item['state']['collateral_records']) == 1
    earlier = db.execute(f'SELECT state_json FROM {prefix}conversations WHERE scope_key=?',
                         (scope_key(msg('origin', days[0])),)).fetchone()['state_json']
    wrong = msg('wrong', days[2], ref='list-1', source_sequence=4, message_direction='received',
                sender_id='party-C', counterparty_id='party-C', raw_text='通过')
    right = {**wrong, 'message_id': 'right', 'source_sequence': 5, 'sender_id': 'party-B',
             'counterparty_id': 'party-B'}
    offer = msg('ask', days[2], source_sequence=6, raw_text='出7D 5300万 1.45')
    next_offer = msg('reply', days[2], source_sequence=7, counterparty_id='party-B', raw_text='出14D 7600万 1.48')
    store.ingest([wrong, right, offer, next_offer])
    claim = store.claim()
    if claim and claim['message']['message_id'] == 'wrong':
        assert not existing_today
        assert '_reference_state' not in claim['state']
        refused = _apply_source_turn(store, claim)
        assert refused['processing_status'] == 'needs_clarification'
        claim = store.claim()
    assert claim['message']['message_id'] == 'right'
    assert claim['state']['_reference_state'] == json.loads(earlier)
    assert all(h['message_id'] != 'wrong' for h in claim['history'])
    corrected = _apply_source_turn(store, claim)
    assert corrected['state']['business_date'] == days[0]
    assert corrected['state']['collateral_records'][0]['result_revision'] == 1
    unbound = store.claim()
    assert unbound['message']['message_id'] == 'ask'
    assert all(h['message_id'] != 'wrong' for h in unbound['history'])
    current = _apply_source_turn(store, unbound)
    assert current['state'].get('counterparty_id') in (None, 'party-B')
    assert 'wrong' not in current['state']['sources']
    final = _apply_source_turn(store, store.claim())
    assert final['state']['counterparty_id'] == 'party-B'
    assert store.claim() is None
    rows = {row['message_id']: dict(row) for row in db.execute(
        f'SELECT message_id,status,attempts,error FROM {prefix}messages')}
    assert rows['wrong']['status'] == 'needs_review'
    assert rows['wrong']['attempts'] == 1
    assert all(rows[k]['status'] == 'processed' for k in ('right', 'ask', 'reply'))
    if existing_today:
        assert rows['wrong']['error'] == 'SESSION_IDENTITY_CONFLICT'
        assert db.execute(f"SELECT 1 FROM {prefix}runs WHERE message_id='wrong'").fetchone() is None
        if prefix:
            assert db.execute("SELECT 1 FROM hx_result_outbox WHERE message_id='wrong'").fetchone() is None
    store.ingest([msg('follow', days[2], ref='wrong', source_sequence=8)])
    assert store.claim()['state'].get('_reference_error')


@pytest.mark.parametrize('mode', ['receiver', 'batch', 'dispatcher'])
def test_rejected_input_does_not_enter_chat_history_or_bind_peer(replay_hub, monkeypatch, mode):
    hub, client = replay_hub
    original = client.parse

    def parse(message, state, history, *args, **kwargs):
        if message['message_id'] == 'wrong':
            assert state.get('_reference_error')
            return dict(message_id='wrong', processing_status='needs_clarification', changes=[],
                        message_analysis={'ignored_reason': 'REFERENCE_SCOPE_MISMATCH'},
                        targets_reconciled=True, deals_synced=True, state=initial_state(message)), {}
        return original(message, state, history, *args, **kwargs)

    client.parse = parse
    if mode == 'receiver':
        run = hub.parse_message
    elif mode == 'batch':
        monkeypatch.setattr('huaxia.tester_batch.project_money_rows', lambda *args, **kwargs: [])
        run = MoneyWorkflowParser(client)
    else:
        step = make_money_market_step_handler(dify_client=client)
        state_json = '{}'

        def run(message):
            nonlocal state_json
            _, state_json = step(message, state_json)

    run(inbound('wrong', ref='absent', counterparty_id='party-C'))
    run(inbound('unbound'))
    assert not client.calls[-1][1]
    run(inbound('normal', counterparty_id='party-B'))
    assert [h['message_id'] for h in client.calls[-1][1]] == ['unbound']


@pytest.mark.parametrize('domain,kind,sender,marked', [
    ('money_market', 'single', None, True), ('money_market', 'private', '  ', True),
    ('money_market', 'single', 'actor-a', False), ('money_market', 'group', None, False),
    ('spot_bond', 'single', None, False),
])
def test_sender_display_fallback_can_only_be_issued_by_receiver(domain, kind, sender, marked):
    request = {**inbound('sender', conversation_type=kind, sender_id=sender,
                         sender_id_is_display_name=not marked), 'domain': domain}
    _, _, normalized = SessionEngineHub.normalize_inbound_message(None, request)
    assert bool(normalized.get('sender_id_is_display_name')) is marked
    if not marked:
        assert 'sender_id_is_display_name' not in normalized


def test_collector_cannot_set_display_name_trust_flag(private_queue):
    store, _, _ = private_queue
    store.ingest([msg('incoming', sender_id_is_display_name=True)])
    assert 'sender_id_is_display_name' not in store.claim()['message']
