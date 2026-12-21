"""接收器运行时的离线回归，只用合成键、隔离数据库和本地请求替身。"""
import json
import logging
import os
import re
import shutil
import sqlite3
import subprocess
import threading
import urllib.error
from contextlib import closing, contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from huaxia import integrations, persistence
from huaxia.context_client import DIFY_QUOTA_EXHAUSTED, DifyRunError
from huaxia.integrations import BackgroundIntegrationCoordinator
from huaxia.msg_receiver_service import MsgReceiverHTTPServer, SessionEngineHub, build_hub_from_env
from huaxia.persistence import UnifiedRelationalStore, make_scope_key


ROOT = Path(__file__).resolve().parents[1]


def _enqueue(store, domain='spot_bond'):
    store.enqueue_im_message(
        source_id='s', message_id='m', domain=domain, session_id='sid',
        immutable_sha256='a' * 64, occurred_at_ms=1, source_sequence=1,
        dispatch_payload={'message_id': 'm'}, available_at_ms=0,
    )


def _row(store):
    with store._driver.transaction(write=False) as cur:
        cur.execute('SELECT status, attempts, quota_attempts, lease_id, available_at_ms, last_error FROM hx_qidian_messages')
        return cur.fetchone()


def _hub(store, domain='spot_bond'):
    hub = object.__new__(SessionEngineHub)
    hub.db_store = store
    hub._tls = threading.local()
    hub._config_lock = threading.Lock()
    hub._quota_pause_lock = threading.Lock()
    hub._quota_paused_until = 0
    hub._quota_pause_seconds = 300
    hub.workflow_source = hub.replay_scope = None
    hub.llm_enabled = True
    hub.tester_sandbox = hub._require_tester_dify = False
    hub.spot_engine_driver = hub.repo_engine_driver = 'auto'
    hub.spot_parser_driver = hub.repo_parser_driver = None
    hub._workflow_cfg = {domain: {'mode': 'auto', 'timeout': 300}}
    hub._dify_clients = {domain: Mock(timeout=300)}
    hub._dsl_executors = {domain: Mock()}
    hub.tester_jobs = Mock()
    hub.logger = logging.getLogger('test.runtime')
    hub._bg_coordinator = BackgroundIntegrationCoordinator(
        claim_and_parse_one=hub._bg_claim_and_parse_one, claim_and_deliver_one=lambda *_: False,
    )
    return hub


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
@pytest.mark.parametrize('failure', ['http', 'run'])
def test_auto_engine_hard_quota_stops_before_dsl_and_preserves_retry_budget(monkeypatch, tmp_path, domain, failure):
    for key in ('BOND_PARSER_URL', 'BOND_PARSER_DRIVER', 'REPO_PARSER_URL', 'REPO_PARSER_DRIVER'):
        monkeypatch.delenv(key, raising=False)
    now = 1_000_000
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: now)
    path = tmp_path / 'queue.db'
    with closing(UnifiedRelationalStore.from_sqlite(path)) as store:
        _enqueue(store, domain)
        hub = _hub(store, domain)
        error = DifyRunError(DIFY_QUOTA_EXHAUSTED)
        if failure == 'http':
            error = urllib.error.HTTPError('https://example.invalid', 429, 'quota', {}, None)
            error.dify_code = 'insufficient_quota'
        hub._dify_clients[domain].parse.side_effect = error
        engine = hub._run_spot_engine if domain == 'spot_bond' else hub._run_money_engine
        hub.parse_message = lambda payload: engine(payload, None, [])
        for count in range(1, 8):
            hub._quota_paused_until = 0
            assert not hub._bg_coordinator.step_parse_once()
            assert not hub._dsl_executors[domain].method_calls
            assert store.load_session(domain, 'sid') is None
            row = _row(store)
            assert row['last_error'].startswith(DIFY_QUOTA_EXHAUSTED)
            assert (row['status'], row['lease_id']) == ('queued', None)
            assert row['attempts'] == row['quota_attempts'] == count
            assert row['available_at_ms'] == now + 300_000
            assert not hub._bg_coordinator.step_parse_once()
            now += 300_000
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        now -= 1
        assert store.claim_next_queued_qidian_message() is None
        now += 1
        hub = _hub(store, domain)
        hub.parse_message = Mock(side_effect=TimeoutError())
        assert hub._bg_coordinator.step_parse_once()
        assert _row(store)['attempts'] - _row(store)['quota_attempts'] == 1
        assert _row(store)['available_at_ms'] == now + 1000
        now += 1000
        claim = store.claim_next_queued_qidian_message()
        assert store.finish_queued_qidian_message(claim)
        assert _row(store)['status'] == 'processed'


def test_quota_storage_type_error_is_not_retried_with_defaults():
    with closing(UnifiedRelationalStore.from_sqlite()) as store:
        _enqueue(store)
        hub = _hub(store)
        hub.parse_message = Mock(side_effect=DifyRunError(DIFY_QUOTA_EXHAUSTED))
        store.finish_queued_qidian_message = Mock(side_effect=TypeError('storage'))
        with pytest.raises(TypeError, match='storage'):
            hub._bg_coordinator.step_parse_once()
        assert store.finish_queued_qidian_message.call_count == 1


@pytest.mark.parametrize('domain', ['spot_bond', 'money_market'])
def test_auto_soft_rate_limit_keeps_existing_fallback(domain, monkeypatch):
    for key in ('BOND_PARSER_URL', 'BOND_PARSER_DRIVER', 'REPO_PARSER_URL', 'REPO_PARSER_DRIVER'):
        monkeypatch.delenv(key, raising=False)
    hub = _hub(None, domain)
    error = urllib.error.HTTPError('https://example.invalid', 429, 'Too Many Requests', {}, None)
    hub._dify_clients[domain].parse.side_effect = error
    engine = hub._run_spot_engine if domain == 'spot_bond' else hub._run_money_engine
    dsl = getattr(hub._dsl_executors[domain], 'execute_' + domain)
    dsl.return_value = ({}, 'dsl')
    assert engine({'message_id': 'm'}, None, []) == ({}, 'dsl')
    dsl.assert_called_once()


def test_quota_between_timeouts_does_not_reset_or_inflate_the_ordinary_count(monkeypatch):
    now = 1_000_000
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: now)
    with closing(UnifiedRelationalStore.from_sqlite()) as store:
        _enqueue(store)
        for _ in range(5):
            for code, extra in [('timeout', {}), (DIFY_QUOTA_EXHAUSTED, {'quota_pause_ms': 300_000})]:
                claim = store.claim_next_queued_qidian_message()
                assert store.finish_queued_qidian_message(claim, error=code, **extra)
                row = _row(store)
                assert row['status'] == 'queued'
                now = row['available_at_ms']
        assert store.finish_queued_qidian_message(store.claim_next_queued_qidian_message(), error='timeout')
        assert _row(store)['status'] == 'failed'


def _turn(store, domain, number):
    store.record_turn_and_outbox(
        domain=domain, session_id='sid', our_party='a', counterparty='b',
        session_epoch='', total_turns=number, state={}, history=[],
        states_by_date={}, histories_by_date={}, created_at='t', updated_at='t',
        turn_no=number, execution_engine='test', message={'message_id': f'm{number}'},
        ui_view={}, engine_result={},
    )


def _legacy(path, *, include_column=False):
    ddl = persistence.SQLITE_SCHEMA_DDL.replace(
        'scope_key TEXT NOT NULL UNIQUE,', "scope_key TEXT NOT NULL DEFAULT ''," if include_column else '',
    )
    with closing(sqlite3.connect(path)) as db:
        db.executescript(ddl)
        for domain in ('money_market', 'spot_bond'):
            db.execute("INSERT INTO hx_sessions (domain, session_id, our_party, counterparty, history_json, "
                       "states_by_date_json, histories_by_date_json, created_at, updated_at) "
                       "VALUES (?, 'sid', 'a', 'b', '[]', '{}', '{}', 't', 't')", (domain,))
        db.commit()


@pytest.mark.parametrize('include_column', [True, False])
def test_legacy_scope_read_only_then_upgrade_restart_and_replay(tmp_path, include_column):
    path = tmp_path / 'legacy.db'
    _legacy(path, include_column=include_column)
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        with pytest.raises((RuntimeError, sqlite3.OperationalError), match='scope_key'):
            store.check_schema()
        store.init_schema()
        assert store.check_schema()['ok']
        for domain in ('money_market', 'spot_bond'):
            _turn(store, domain, 1)
            _turn(store, domain, 2)
    with closing(UnifiedRelationalStore.from_sqlite(path)) as store:
        store.init_schema()
        for domain in ('money_market', 'spot_bond'):
            assert store.load_tester_turn(domain, 'sid', 'm1')[1]['domain'] == domain
            assert len(store.load_earlier_turns(domain, 'sid', '', 2)['turns']) == 1
        with store._driver.transaction() as cur:
            with pytest.raises(sqlite3.IntegrityError):
                cur.execute('UPDATE hx_sessions SET scope_key=?', (make_scope_key('spot_bond', 'sid'),))


def test_wrong_scope_refuses_migration_without_partial_changes(tmp_path):
    path = tmp_path / 'wrong.db'
    _legacy(path, include_column=True)
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        with store._driver.transaction() as cur:
            cur.execute("UPDATE hx_sessions SET scope_key=? WHERE domain='spot_bond'", ('f' * 64,))
        with pytest.raises(RuntimeError, match='scope_key'):
            store.init_schema()
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT scope_key FROM hx_sessions ORDER BY domain')
            assert [r['scope_key'] for r in cur.fetchall()] == ['', 'f' * 64]


def test_old_opaque_scope_is_archived_only_on_explicit_upgrade_and_dry_run_lists_indexes(tmp_path):
    from deploy.scaffolding.migrate_storage import migrate_database

    path = tmp_path / 'opaque.db'
    _legacy(path, include_column=True)
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        with store._driver.transaction() as cur:
            cur.execute("UPDATE hx_sessions SET scope_key='old-ref' WHERE domain='money_market'")
            for index in persistence.REQUIRED_QUEUE_INDEXES:
                cur.execute(f'DROP INDEX {index}')
        plan = migrate_database(store, dry_run=True)
        assert {r['index'] for r in plan['planned_add_indexes']} >= {
            'uk_hx_sessions_scope', *persistence.REQUIRED_QUEUE_INDEXES,
        }
        assert 'legacy_scope_key' in {r['column'] for r in plan['planned_add_columns']}
        assert plan['session_scope_migration']['legacy'] == 1
        with store._driver.transaction(write=False) as cur:
            cur.execute('PRAGMA table_info(hx_sessions)')
            assert all(r['name'] != 'legacy_scope_key' for r in cur.fetchall())
        assert migrate_database(store)['ok']
        assert not migrate_database(store, dry_run=True)['planned_add_indexes']
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT domain, scope_key, legacy_scope_key FROM hx_sessions ORDER BY domain')
            cash, bond = cur.fetchall()
            assert cash['legacy_scope_key'] == 'old-ref'
            assert bond['legacy_scope_key'] is None
            for row in (cash, bond):
                assert row['scope_key'] == make_scope_key(row['domain'], 'sid')


@pytest.mark.parametrize('issue', ['duplicate', 'dependency', 'wrong_owner', 'existing_archive'])
def test_legacy_reference_or_key_conflicts_abort_before_business_changes(tmp_path, issue):
    path = tmp_path / 'conflict.db'
    _legacy(path, include_column=True)
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        with store._driver.transaction() as cur:
            cur.execute("UPDATE hx_sessions SET scope_key='old-ref' WHERE domain='money_market'")
            if issue == 'duplicate':
                cur.execute("UPDATE hx_sessions SET scope_key='old-ref'")
            if issue == 'dependency':
                cur.execute('CREATE UNIQUE INDEX old_key ON hx_sessions(scope_key)')
                cur.execute('CREATE TABLE local_ref (ref TEXT REFERENCES hx_sessions(scope_key))')
                cur.execute("INSERT INTO local_ref VALUES ('old-ref')")
            if issue == 'wrong_owner':
                cur.execute("UPDATE hx_sessions SET scope_key=? WHERE domain='spot_bond'",
                            (make_scope_key('money_market', 'sid'),))
            if issue == 'existing_archive':
                cur.execute('ALTER TABLE hx_sessions ADD COLUMN legacy_scope_key TEXT')
                cur.execute("UPDATE hx_sessions SET legacy_scope_key='preserve-me'")
            cur.execute('SELECT * FROM hx_sessions ORDER BY domain')
            before = cur.fetchall()
        with pytest.raises(RuntimeError, match='DB_MIGRATION_CONFLICT'):
            store.init_schema()
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_sessions ORDER BY domain')
            assert cur.fetchall() == before


def test_dba_upgrade_defines_the_same_new_tables_and_incremental_queue_indexes():
    safe = (ROOT / 'deploy/scaffolding/schema.migrate.safe.mysql.sql').read_text(encoding='utf-8')

    def table_definitions(text):
        return re.findall(r'CREATE TABLE IF NOT EXISTS hx_\w+ .*?ENGINE=InnoDB.*?;', text, flags=re.S)

    tables = table_definitions(safe)
    assert len(tables) == len(persistence.ALL_UNIFIED_TABLES) == 13
    assert tables == table_definitions(persistence.MYSQL_SCHEMA_PATH.read_text(encoding='utf-8'))
    for name, columns in persistence.REQUIRED_QUEUE_INDEXES.items():
        assert f"ADD KEY {name} ({', '.join(columns)})" in safe
    assert 'ADD COLUMN quota_attempts' in safe
    assert 'legacy_scope_key' in safe and 'DB_MIGRATION_CONFLICT' in safe


def test_backfill_across_multiple_pages_and_upgrade_old_retry_schema(tmp_path):
    path = tmp_path / 'pages.db'
    ddl = persistence.SQLITE_SCHEMA_DDL.replace('scope_key TEXT NOT NULL UNIQUE,', '').replace(
        'quota_attempts INTEGER NOT NULL DEFAULT 0,', '')
    with closing(sqlite3.connect(path)) as db:
        db.executescript(ddl)
        db.executemany(
            "INSERT INTO hx_sessions (domain, session_id, our_party, counterparty, history_json, "
            "states_by_date_json, histories_by_date_json, created_at, updated_at) "
            "VALUES ('spot_bond', ?, 'a', 'b', '[]', '{}', '{}', 't', 't')",
            [(f'流水-{i}',) for i in range(1033)],
        )
        db.commit()
    with closing(UnifiedRelationalStore.from_sqlite(path)) as store:
        assert store.check_schema()['ok']
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT session_id, scope_key FROM hx_sessions')
            rows = cur.fetchall()
            assert len(rows) == 1033
            assert all(r['scope_key'] == make_scope_key('spot_bond', r['session_id']) for r in rows)
            cur.execute('PRAGMA table_info(hx_sessions)')
            assert all(r['name'] != 'legacy_scope_key' for r in cur.fetchall())
        _enqueue(store)
        assert _row(store)['quota_attempts'] == 0


@pytest.mark.parametrize('name', ['ix_hx_qidian_msg_batch', 'ix_hx_qidian_msg_sid'])
def test_required_indexes_missing_and_wrong_order_are_detected_without_ddl(tmp_path, name):
    with closing(UnifiedRelationalStore.from_sqlite(tmp_path / 'index.db')) as store:
        with store._driver.transaction() as cur:
            cur.execute(f'DROP INDEX {name}')
        with pytest.raises(RuntimeError, match=name):
            store.check_schema()
        store.init_schema()
        assert store.check_schema()['ok']
        with store._driver.transaction() as cur:
            cur.execute(f'DROP INDEX {name}')
            cur.execute(f'CREATE INDEX {name} ON hx_qidian_messages (status, batch_id, source_id)')
        with pytest.raises(RuntimeError, match=name):
            store.check_schema()


def test_disabled_migration_blocks_startup_without_changing_old_table(tmp_path, monkeypatch):
    path = tmp_path / 'legacy.db'
    _legacy(path, include_column=True)
    monkeypatch.setenv('DB_BACKEND', 'sqlite')
    monkeypatch.setenv('SQLITE_DB_PATH', str(path))
    monkeypatch.setenv('DB_AUTO_MIGRATE', 'false')
    with pytest.raises(RuntimeError, match='scope_key'):
        build_hub_from_env(logging.getLogger('test.runtime'), start_background_tasks=False)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT COUNT(*) FROM hx_sessions WHERE scope_key=''").fetchone()[0] == 2


@pytest.mark.parametrize('definition', [
    '(status, session_id, occurred_at_ms)',
    '(session_id, status, occurred_at_ms) WHERE status = \'queued\'',
    '(substr(session_id,1,4), status, occurred_at_ms)',
])
def test_second_invalid_index_stops_before_any_scope_changes(tmp_path, definition):
    from deploy.scaffolding.migrate_storage import migrate_database

    path = tmp_path / 'index-conflict.db'
    _legacy(path, include_column=True)
    name = 'ix_hx_qidian_msg_sid'
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        with store._driver.transaction() as cur:
            cur.execute(f'DROP INDEX {name}')
            cur.execute(f'CREATE INDEX {name} ON hx_qidian_messages {definition}')
            cur.execute("UPDATE hx_sessions SET scope_key='opaque' WHERE domain='money_market'")
        for run in (lambda: migrate_database(store, dry_run=True), store.init_schema,
                    lambda: migrate_database(store, verify=False)):
            with pytest.raises(RuntimeError, match=name):
                run()
            with store._driver.transaction(write=False) as cur:
                cur.execute('SELECT scope_key FROM hx_sessions ORDER BY domain')
                assert [r['scope_key'] for r in cur.fetchall()] == ['opaque', '']
                cur.execute('PRAGMA table_info(hx_sessions)')
                assert 'legacy_scope_key' not in {row['name'] for row in cur.fetchall()}


def test_second_mysql_prefix_index_rejected_before_driver_initialization():
    cursor = Mock()
    name = 'ix_hx_qidian_msg_sid'
    cursor.fetchall.return_value = [
        {'Key_name': name, 'Column_name': col, 'Non_unique': 1, 'Seq_in_index': i,
         'Sub_part': 120 if i == 1 else None}
        for i, col in enumerate(persistence.REQUIRED_QUEUE_INDEXES[name], 1)
    ]
    driver = Mock(dialect='mysql')
    driver.transaction.side_effect = lambda **_: nullcontext(cursor)
    store = UnifiedRelationalStore(driver, auto_init=False)
    with pytest.raises(RuntimeError, match=name):
        store.init_schema()
    driver.init_schema.assert_not_called()


@pytest.mark.parametrize('has_counter', [False, True])
def test_second_legacy_quota_reset_is_one_time_and_only_for_eligible_pending_rows(tmp_path, has_counter):
    from deploy.scaffolding.migrate_storage import migrate_database

    path = tmp_path / 'legacy-quota.db'
    hard = DIFY_QUOTA_EXHAUSTED + ':hard'
    rows = [
        ('eligible', 'queued', None, hard), ('held', 'queued', 'owner', hard),
        ('failed', 'failed', None, hard), ('processed', 'processed', None, hard),
        ('awaiting', 'awaiting_file', None, hard), ('ordinary', 'queued', None, 'timeout'),
        ('new-format', 'queued', None, DIFY_QUOTA_EXHAUSTED), ('other', 'queued', None, 'x' + hard),
        ('wildcard', 'queued', None, 'DIFYXQUOTAXEXHAUSTED:hard'),
    ]
    ddl = persistence.SQLITE_SCHEMA_DDL
    if not has_counter:
        ddl = ddl.replace('quota_attempts INTEGER NOT NULL DEFAULT 0,', '')
    with closing(sqlite3.connect(path)) as db:
        db.executescript(ddl)
        db.executemany(
            "INSERT INTO hx_qidian_messages (message_id, status, lease_id, last_error, source_id, "
            "batch_id, domain, session_id, immutable_sha256, attempts, available_at_ms, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, 's', 'b', 'spot_bond', 'sid', 'x', 6, 100, 't', 't')", rows,
        )
        if has_counter:
            db.execute("UPDATE hx_qidian_messages SET quota_attempts=2 WHERE message_id='other'")
            db.execute("UPDATE hx_qidian_messages SET last_error=? WHERE message_id='other'", (hard,))
        db.commit()
    with closing(UnifiedRelationalStore.from_sqlite(path, auto_init=False)) as store:
        report = migrate_database(store, dry_run=True)
        assert report['legacy_quota_recovery_count'] == 1
        with store._driver.transaction(write=False) as cur:
            cur.execute("SELECT COUNT(*) AS n FROM hx_runtime_configs")
            assert cur.fetchone()['n'] == 0
        store.init_schema()
        assert migrate_database(store, dry_run=True)['legacy_quota_recovery_count'] == 0
        with store._driver.transaction() as cur:
            cur.execute('SELECT message_id, attempts, quota_attempts, last_error, available_at_ms FROM hx_qidian_messages')
            got = {row['message_id']: row for row in cur.fetchall()}
            for mid, _, _, error in rows:
                row = got[mid]
                assert row['attempts'] == 6 and row['available_at_ms'] == 100
                assert row['last_error'] == (hard if mid == 'other' and has_counter else error)
                assert row['quota_attempts'] == (6 if mid == 'eligible' else 2 if has_counter and mid == 'other' else 0)
            cur.execute("UPDATE hx_qidian_messages SET status='processed' WHERE message_id<>'eligible'")
    with closing(UnifiedRelationalStore.from_sqlite(path)) as store:
        claim = store.claim_next_queued_qidian_message()
        assert store.finish_queued_qidian_message(claim, error='timeout')
        with store._driver.transaction() as cur:
            cur.execute("SELECT status, attempts, quota_attempts FROM hx_qidian_messages WHERE message_id='eligible'")
            assert cur.fetchone() == {'status': 'queued', 'attempts': 7, 'quota_attempts': 6}
            cur.execute("UPDATE hx_qidian_messages SET status='queued', last_error=? WHERE message_id='ordinary'", (hard,))
        store.init_schema()
        with store._driver.transaction(write=False) as cur:
            cur.execute("SELECT quota_attempts FROM hx_qidian_messages WHERE message_id='ordinary'")
            assert cur.fetchone()['quota_attempts'] == 0


def test_second_unified_lease_expired_while_waiting_for_row_lock(monkeypatch):
    clock = [1000]
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: clock[0])
    with closing(UnifiedRelationalStore.from_sqlite()) as store:
        _enqueue(store)
        claim = store.claim_next_queued_qidian_message(lease_ms=5000)
        original = store._driver.transaction

        @contextmanager
        def delayed(**kwargs):
            with original(**kwargs) as cur:
                execute = cur.execute

                def after_lock(sql, args=()):
                    execute(sql, args)
                    clock[0] = 6001

                cur.execute = after_lock
                yield cur

        monkeypatch.setattr(store._driver, 'transaction', delayed)
        assert not store.renew_queued_qidian_message(claim, lease_ms=5000)
        assert _row(store)['available_at_ms'] == 6000
        assert store.claim_next_queued_qidian_message()['lease_id'] != claim['lease_id']
        assert not store.finish_queued_qidian_message(claim)


@pytest.mark.parametrize('action', ['renew', 'commit', 'fail'])
def test_second_bank_expiry_during_row_lock_does_not_revive_or_settle(bank, bank_store, monkeypatch, action):
    _, mysql_store = bank
    store, db, clock = bank_store
    claim = store.claim(lease_seconds=5)
    original = store._transaction

    @contextmanager
    def delayed():
        with original() as cur:
            execute = cur.execute

            def after_lock(sql, args=()):
                result = execute(sql, args)
                clock[0] = 1006
                return result

            cur.execute = after_lock
            yield cur

    monkeypatch.setattr(store, '_transaction', delayed)
    if action == 'renew':
        assert not store.renew_parse_lease(claim, 180)
    if action == 'commit':
        monkeypatch.setattr(mysql_store, '_response_status', lambda *_: 'processed')
        with pytest.raises(ValueError, match='STALE_RESPONSE_NOT_COMMITTED'):
            store.commit_result(claim, {'state': {'version': 2}}, 1.0)
    if action == 'fail':
        monkeypatch.setattr(mysql_store, 'mark_failed_state', lambda *_: {})
        store.fail(claim, 'timeout', retry=False)
    live = db.execute('SELECT lease_until, lease_id, version FROM hx_conversations').fetchone()
    assert tuple(live) == (1005, claim['lease_id'], 1)
    replacement = store.claim()
    assert replacement['lease_id'] != claim['lease_id']
    assert not store.release(claim, backoff_seconds=300, reason='quota_exhausted')
    assert db.execute('SELECT lease_id FROM hx_conversations').fetchone()[0] == replacement['lease_id']


def test_second_unified_expired_owner_may_finish_only_before_takeover(monkeypatch):
    clock = [1000]
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: clock[0])
    with closing(UnifiedRelationalStore.from_sqlite()) as store:
        _enqueue(store)
        claim = store.claim_next_queued_qidian_message(lease_ms=5000)
        clock[0] = 6001
        assert not store.renew_queued_qidian_message(claim, lease_ms=5000)
        assert store.finish_queued_qidian_message(claim)
        assert _row(store)['status'] == 'processed'


def test_consumer_renews_while_running_then_stale_lease_cannot_write(tmp_path, monkeypatch):
    path = tmp_path / 'coord.db'
    now = 1_000_000
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: now)
    monkeypatch.setattr(integrations, 'PARSE_LEASE_SECONDS', 0.15, raising=False)
    with closing(UnifiedRelationalStore.from_sqlite(path)) as first, \
            closing(UnifiedRelationalStore.from_sqlite(path)) as second:
        _enqueue(first)
        a, b = _hub(first), _hub(second)
        renewed = threading.Event()
        renew = first.renew_queued_qidian_message

        def observe(*args, **kwargs):
            owned = renew(*args, **kwargs)
            if owned:
                renewed.set()
            return owned

        def slow(_):
            nonlocal now
            lease = a._tls.queue_claim
            deadline = _row(first)['available_at_ms']
            now = deadline - 1000
            assert renewed.wait(3)
            now = deadline + 1
            assert _row(first)['available_at_ms'] > now
            assert not b._bg_coordinator.step_parse_once()
            assert first.finish_queued_qidian_message(lease)

        first.renew_queued_qidian_message = observe
        a.parse_message = slow
        assert a._bg_coordinator.step_parse_once()
        assert _row(second)['status'] == 'processed'
        assert _row(second)['attempts'] == 1


def test_expired_unrenewed_claim_can_be_taken_over_only_by_new_owner(tmp_path, monkeypatch):
    path = tmp_path / 'takeover.db'
    now = 1_000_000
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: now)
    with closing(UnifiedRelationalStore.from_sqlite(path)) as first, \
            closing(UnifiedRelationalStore.from_sqlite(path)) as second:
        _enqueue(first)
        old = first.claim_next_queued_qidian_message(lease_ms=5000)
        now += 5001
        new = second.claim_next_queued_qidian_message()
        assert old['lease_id'] != new['lease_id']
        assert not first.renew_queued_qidian_message(old, lease_ms=180_000)
        assert not first.finish_queued_qidian_message(old, error=DIFY_QUOTA_EXHAUSTED, quota_pause_ms=300_000)
        assert not first.finish_queued_qidian_message(old)
        assert _row(first)['lease_id'] == new['lease_id']
        assert second.finish_queued_qidian_message(new)


@pytest.mark.skipif(not shutil.which('node'), reason='Node runtime required')
def test_static_client_polls_only_original_ticket_and_stops_on_mismatch_or_user_stop():
    script = r"""
      import assert from 'node:assert/strict';
      import {readFileSync} from 'node:fs';
      const source = readFileSync(process.env.API_PATH, 'utf8');
      const {BackendApiClient} = await import('data:text/javascript;base64,' + Buffer.from(source).toString('base64'));
      const ticket = {domain: 'money_market', session_id: 'sid', message_id: 'mid'};
      const api = new BackendApiClient({baseUrl: ''});
      let now = 0;
      Date.now = () => now;
      globalThis.setTimeout = (done, delay) => { now += delay + 120000; done(); };
      for (const sample of ['delayed', 'gateway', 'mismatch', 'stop', 'unknown', 'failed', 'lost']) {
        let posts = 0, gets = 0;
        api.requestJson = async (method, route, body) => {
          if (method === 'POST') {
            posts++;
            assert.equal(route, '/v1/messages/parse?async=1');
            assert.deepEqual(body, ticket);
            if (sample === 'gateway') return {ok: false, status: 504, data: {}};
            return {ok: true, status: 202, data: {...ticket, status: 'queued'}};
          }
          assert.equal(method, 'GET');
          assert.equal(route, '/v1/messages/parse/status?' + new URLSearchParams(ticket));
          assert.ok(++gets <= 18);
          if (sample === 'lost') return {ok: false, status: 503, data: {}};
          if (sample === 'unknown') return {ok: false, status: 504, data: {error: 'PARSE_OUTCOME_UNKNOWN'}};
          if (sample === 'failed') return {ok: false, status: 429, data: {...ticket, status: 'failed', error: 'DIFY_QUOTA_EXHAUSTED'}};
          if (sample === 'mismatch') return {ok: true, status: 202, data: {...ticket, session_id: 'other', status: 'running'}};
          if (gets < 12) return {ok: true, status: 202, data: {...ticket, status: 'running'}};
          return {ok: true, status: 200, data: {...ticket, status: 'succeeded',
            turn: {...ticket, message: {message_id: ticket.message_id}, ui_view: {}}}};
        };
        const result = await api.parseMessage(ticket, () => sample === 'stop' && gets >= 2);
        assert.equal(posts, 1);
        assert.equal(result.ok, ['delayed', 'gateway'].includes(sample));
        if (sample === 'stop') assert.equal(gets, 2);
        if (sample === 'mismatch' || sample === 'unknown') assert.equal(gets, 1);
        if (!result.ok) assert.equal(result.data.message_id, ticket.message_id);
      }
    """
    proc = subprocess.run(
        ['node', '--input-type=module', '-e', script], env={**os.environ, 'API_PATH': str(ROOT / 'frontend/js/api.js')},
        timeout=15, capture_output=True, check=False,
    )
    assert proc.returncode == 0


@pytest.fixture
def bank(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / 'deploy/intranet'))
    from runtime import mysql_store, service

    return service, mysql_store


@pytest.fixture
def bank_store(bank):
    """用 SQLite 执行实际行内领取及释放 SQL，仅转换方言和时钟。"""
    _, mysql_store = bank
    store = mysql_store.MySQLStore(None, skip_locked=False)
    db = sqlite3.connect(':memory:', check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.executescript("""
        CREATE TABLE hx_conversations (scope_key TEXT PRIMARY KEY, lease_id TEXT, lease_until INTEGER,
                                       version INTEGER, state_json TEXT, updated_at INTEGER);
        CREATE TABLE hx_messages (message_key BLOB PRIMARY KEY, scope_key TEXT, status TEXT, attempts INTEGER,
                                  raw_json TEXT, original_images_json TEXT, source_complete INTEGER,
                                  occurred_at INTEGER, source_sequence INTEGER, received_at INTEGER,
                                  privacy_filtered INTEGER, parsed_json TEXT);
        INSERT INTO hx_conversations VALUES ('s',NULL,NULL,1,'{}',0);
    """)
    db.execute("""INSERT INTO hx_messages VALUES (?, 's', 'pending', 0, '{"message_id":"m"}', NULL, 1, 0, 1, 2, 0, NULL)""",
               (mysql_store._id('m'),))
    db.commit()
    clock = [1000]

    class Cursor:
        def execute(self, sql, args=()):
            sql = sql.replace('TIMESTAMPADD(SECOND,%s,UTC_TIMESTAMP(6))', '(UTC_TIMESTAMP(6)+%s)')
            sql = sql.replace('UTC_TIMESTAMP(6)', str(clock[0])).replace('%s', '?').replace(' FOR UPDATE', '')
            self.cur = db.execute(sql, args)
            return self.cur.rowcount

        def fetchone(self):
            row = self.cur.fetchone()
            return dict(row) if row else None

        def fetchall(self):
            return [dict(row) for row in self.cur.fetchall()]

    @contextmanager
    def tx():
        with db:
            yield Cursor()

    store._transaction = tx
    with closing(db):
        yield store, db, clock


def test_bank_quota_and_busy_do_not_consume_attempts_and_stale_release_is_ignored(bank, bank_store, monkeypatch):
    service, _ = bank
    store, db, clock = bank_store
    monkeypatch.setenv('PARSE_QUOTA_PAUSE_SECONDS', '300')
    monkeypatch.setenv('PARSE_MAX_ATTEMPTS', '3')
    monkeypatch.setenv('PARSE_RETRY_BASE_SECONDS', '2')
    client = Mock(timeout=300)
    client.parse.side_effect = DifyRunError(DIFY_QUOTA_EXHAUSTED)
    redis = Mock()
    redis.acquire_session_lock.return_value = False
    coordinator = service.ScopeCoordinator(redis)
    for _ in range(4):
        assert coordinator.claim_parse(store, 180) is None
        assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 0
        with pytest.raises(DifyRunError):
            service.drain(store, client, {}, 1, threading.Event())
        assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 0
        assert db.execute('SELECT lease_until FROM hx_conversations').fetchone()[0] == clock[0] + 300
        clock[0] += 299
        assert store.claim() is None
        clock[0] += 1
    client.parse.side_effect = TimeoutError()
    with pytest.raises(TimeoutError):
        service.drain(store, client, {}, 1, threading.Event())
    assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 1
    clock[0] += 2
    old = store.claim(lease_seconds=180)
    clock[0] += 125
    assert store.renew_parse_lease(old, 180)
    clock[0] += 120
    assert store.claim() is None
    clock[0] += 61
    new = store.claim()
    assert new['attempts'] == 3
    assert not store.renew_parse_lease(old, 180)
    assert not store.release(old, reason='session_lock_busy')
    assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 3
    assert store.release(new, backoff_seconds=300, reason='quota_exhausted')
    assert not store.release(new, backoff_seconds=300, reason='quota_exhausted')
    assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 2
    assert db.execute('SELECT lease_until FROM hx_conversations').fetchone()[0] == clock[0] + 300


def test_bank_short_renewable_lease_and_separate_timeout(bank, monkeypatch):
    service, _ = bank
    monkeypatch.setattr(service.feed, 'api_token', lambda _: 'test')
    monkeypatch.setattr(service, 'endpoint', lambda _: 'https://example.invalid')
    monkeypatch.setattr(service, 'required', lambda _: 'test')
    monkeypatch.setenv('HTTP_TIMEOUT_SECONDS', '1200')
    monkeypatch.setenv('DOWNSTREAM_HTTP_TIMEOUT_SECONDS', '47')
    assert service.BankClient(opener=object()).timeout == 1200
    assert service.Downstream(object()).timeout == 47
    store = Mock()
    store.claim.return_value = None
    assert service.drain(store, Mock(timeout=300), {}, 1, threading.Event()) == (0, 0)
    assert store.claim.call_args.kwargs['lease_seconds'] <= 300


def test_bank_release_internal_type_error_does_not_repeat(bank):
    service, _ = bank
    store = Mock()
    store.release.side_effect = TypeError('database')
    with pytest.raises(TypeError, match='database'):
        service._release_claim(store, {}, backoff_seconds=30)
    assert store.release.call_count == 1


def test_bank_heartbeat_renews_matching_mysql_and_redis_lease_only_during_parse(bank, bank_store, monkeypatch):
    service, _ = bank
    store, db, clock = bank_store
    redis, client = Mock(), Mock(timeout=300)
    renewed = threading.Event()
    monkeypatch.setattr(integrations, 'PARSE_LEASE_SECONDS', 0.15)
    redis.renew_session_lock.side_effect = lambda *_: renewed.set()
    coordinator = service.ScopeCoordinator(redis)

    def slow(*args, **kwargs):
        clock[0] += 100
        assert renewed.wait(2)
        assert db.execute('SELECT lease_until FROM hx_conversations').fetchone()[0] == clock[0] + 180
        raise DifyRunError(DIFY_QUOTA_EXHAUSTED)

    client.parse.side_effect = slow
    with pytest.raises(DifyRunError):
        service.drain(store, client, {}, 1, threading.Event(), coordinator=coordinator)
    assert redis.renew_session_lock.call_args == redis.acquire_session_lock.call_args
    assert db.execute('SELECT lease_id FROM hx_conversations').fetchone()[0] is None
    assert coordinator.active_counts() == (0, 0)


def test_bank_mismatched_attempt_rolls_back_release_and_delay(bank_store):
    store, db, _ = bank_store
    claim = store.claim()
    before = db.execute('SELECT lease_id, lease_until FROM hx_conversations').fetchone()
    with pytest.raises(RuntimeError, match='PARSE_RELEASE_ATTEMPT_CONFLICT'):
        store.release({**claim, 'attempts': 4}, backoff_seconds=300, reason='quota_exhausted')
    assert before == db.execute('SELECT lease_id, lease_until FROM hx_conversations').fetchone()
    assert db.execute('SELECT attempts FROM hx_messages').fetchone()[0] == 1


def test_redis_lease_renewal_requires_existing_token(bank):
    from runtime.redis_client import RedisClient, RedisError

    redis = object.__new__(RedisClient)
    redis.key_prefix = 'offline'
    redis.command = Mock(side_effect=[1, 0, RedisError()])
    assert redis.renew_session_lock('parse', 's', 'owner', 180)
    assert not redis.renew_session_lock('parse', 's', 'old', 180)
    assert not redis.renew_session_lock('parse', 's', 'old', 180)
    op, script, count, key, token, ttl = redis.command.call_args_list[0].args
    assert (op, count, key, token, ttl) == ('EVAL', 1, 'offline:lock:parse:s', 'owner', 180000)
    assert "redis.call('get',KEYS[1])==ARGV[1]" in script
    assert "redis.call('pexpire',KEYS[1],ARGV[2])" in script


def test_http_idle_timeout_and_websocket_quota_are_separate_without_listening(monkeypatch):
    monkeypatch.setenv('RECEIVER_MAX_WS', '1')
    monkeypatch.setenv('RECEIVER_HTTP_IDLE_TIMEOUT_SECONDS', '18')
    ready, done = threading.Event(), threading.Event()
    transferred = []

    def handler(request, address, server):
        transferred.append(server.transfer_to_ws())
        ready.set()
        done.wait(3)

    with MsgReceiverHTTPServer(('127.0.0.1', 0), handler, bind_and_activate=False, max_workers=4) as server:
        request = Mock()
        try:
            server.process_request(request, ('127.0.0.1', 0))
            assert ready.wait(2)
            request.settimeout.assert_called_once_with(18)
            assert transferred == [True]
            assert not server._ws_slots.acquire(blocking=False)
            for _ in range(4):
                assert server._http_slots.acquire(blocking=False)
            assert not server._http_slots.acquire(blocking=False)
            for _ in range(4):
                server._http_slots.release()
        finally:
            done.set()
            server._http_pool.shutdown(wait=True)
        assert server._ws_slots.acquire(blocking=False)
        server._ws_slots.release()


def test_ws_snapshot_limit_falls_back_and_clamps():
    from huaxia.ws_hub import _snapshot_limit

    for bad in ('invalid', [], {}, '1.5', None, float('inf')):
        assert _snapshot_limit(bad) == 300
    assert _snapshot_limit('9999') == 1000
    assert _snapshot_limit('-2') == 1
    assert _snapshot_limit('25') == 25


@pytest.mark.parametrize('domain, prefix, timeout_env', [
    ('spot_bond', 'MSG_TESTER_BATCH', 'DIFY_SPOT_BOND_TIMEOUT_SECONDS'),
    ('money_market', 'MSG_TESTER_MONEY_BATCH', 'DIFY_MONEY_TIMEOUT_SECONDS'),
])
def test_standalone_uses_domain_timeout(monkeypatch, domain, prefix, timeout_env):
    from huaxia import tester_batch

    monkeypatch.setenv(prefix + '_MODE', 'dify')
    monkeypatch.setenv(prefix + '_DIFY_URL', 'https://example.invalid')
    monkeypatch.setenv(prefix + '_API_KEY', 'synthetic')
    monkeypatch.delenv(timeout_env, raising=False)
    gateway = SimpleNamespace(supports_replay=False)
    assert tester_batch.configured_parser(tester_gateway=gateway, domain=domain).client.timeout == 300
    monkeypatch.setenv(timeout_env, '457')
    assert tester_batch.configured_parser(tester_gateway=gateway, domain=domain).client.timeout == 457


def test_actual_gateway_uses_replay_wait_budget_instead_of_default(monkeypatch):
    from huaxia.msg_tester_web import ReceiverGatewayClient
    from huaxia.tester_batch import ReceiverReplayParser
    from huaxia.tester_replay import ReplayRegistry

    hub = _hub(None)
    hub.workflow_revision = {'spot_bond': 0}
    hub._own_identity_profile = lambda: {}
    registry = ReplayRegistry(hub, Mock)
    gateway = ReceiverGatewayClient('http://127.0.0.1:1', timeout=900)
    seen = []

    @contextmanager
    def local_open(request, *, timeout):
        seen.append(timeout)
        data = json.loads(request.data)
        if data['action'] == 'turn':
            obj = {'turn': {'domain': 'spot_bond', 'session_id': 'sid', 'message': {'message_id': 'x-mid'},
                            'workflow_id': 'w', 'workflow_run_id': 'r', 'engine_result': {}}}
        else:
            _, obj = registry.handle(data)
        yield SimpleNamespace(status=200, read=lambda: json.dumps(obj).encode())

    monkeypatch.setattr(gateway._opener, 'open', local_open)
    monkeypatch.setattr('huaxia.tester_replay.DIFY_MAX_ATTEMPTS', 3)
    monkeypatch.setattr('huaxia.tester_replay.DIFY_MODEL_OUTPUT_RETRIES', 1)
    parser = ReceiverReplayParser(gateway, 'spot_bond')
    try:
        parser.begin([{'session': 'sid', 'mid': 'mid'}])
        parser({'message_id': 'x-mid', 'session_id': 'sid'})
        assert seen == [900, 1230]
    finally:
        parser.close()
        registry.close()
