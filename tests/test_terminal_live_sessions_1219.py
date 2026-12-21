"""仅用合成标识、临时库和进程内回执验证联网调度，不连接外部服务。"""
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from types import SimpleNamespace

import pytest

from huaxia.tester_live_inbox import LiveInbox
from huaxia.tester_live_protocol import normalize_live_message
from huaxia.tester_live_runtime import LiveChannel, tester_settings as read_tester_settings


def _body(mid, *, seq=1, peer='p', account='a', sent=False, **extra):
    return {
        'post_type': 'message_sent' if sent else 'message', 'message_type': 'private',
        'message_id': str(mid), 'message_seq': seq, 'time': 1797408000,
        'self_id': account, 'user_id': account if sent else peer, 'target_id': peer,
        'message': '0', **extra,
    }


def _record(mid, *, collector='src', **kw):
    return normalize_live_message(_body(mid, **kw), collector_id=collector)


@pytest.fixture
def inbox(tmp_path):
    queue = LiveInbox(tmp_path / 'inbox.sqlite3', 'unit', reorder_ms=0)
    try:
        yield queue
    finally:
        queue.close()


def test_live_queue_one_quantum_per_session(inbox):
    for i in (3, 2, 1):
        inbox.admit(_record(i, seq=i))
    inbox.admit(_record(1, peer='q'))
    a1 = inbox.claim()
    assert a1['sequence'] == 1
    inbox.finish(a1['id'], 'succeeded')
    b1 = inbox.claim()
    assert b1['event']['peer_id'] == 'q'
    a2 = inbox.claim()
    assert a2['sequence'] == 2
    assert inbox.claim() is None
    inbox.finish(b1['id'], 'failed')
    inbox.finish(a2['id'], 'succeeded')
    a3 = inbox.claim()
    assert a3['sequence'] == 3
    assert a1['internal_session'] == a2['internal_session'] == a3['internal_session']


def test_late_before_and_after_commit_survives_restart(tmp_path):
    path = tmp_path / 'order.sqlite3'
    queue = LiveInbox(path, 'unit', reorder_ms=0)
    try:
        queue.admit(_record(3, seq=3))
        first = queue.claim()
        queue.admit(_record(2, seq=2))
        assert queue.claim() is None
        queue.finish(first['id'], 'succeeded')
    finally:
        queue.close()
    queue = LiveInbox(path, 'unit', reorder_ms=0)
    try:
        queue.admit(_record(1, seq=99, time=1797407999))
        queue.admit(_record(4, seq=3))
        next_task = queue.claim()
        assert next_task['message_id'] == '4'
        assert next_task['internal_session'] == first['internal_session']
        queue.finish(next_task['id'], 'succeeded')
        assert queue.claim() is None
        events = queue.events(0, 10)['events']
        skipped = [r for r in events if r['status'] == 'skipped']
        assert len(skipped) == 2
        assert all(r['error'] == 'MESSAGE_OUT_OF_ORDER' and not r['turn'] for r in skipped)
        assert queue.admit(_record(2, seq=2))[1]['duplicate']
    finally:
        queue.close()


def test_duplicate_concurrent_submissions_and_independent_scopes(inbox):
    original = _record(1)
    with ThreadPoolExecutor(6) as pool:
        results = list(pool.map(inbox.admit, [original] * 24))
    assert sum(not ack['duplicate'] for _, ack in results) == 1
    assert inbox.admit(_record(1, message='1'))[0] == 409
    for key, value in [('account', 'b'), ('peer', 'q'), ('collector', 'other'), ('session_id', 's')]:
        assert not inbox.admit(_record(1, **{key: value}))[1]['duplicate']
    assert len({inbox.claim()['internal_session'] for _ in range(5)}) == 5
    assert inbox.claim() is None


def test_live_slow_and_unknown_only_block_own_session(tmp_path):
    queue = LiveInbox(tmp_path / 'channel.sqlite3', 'unit', reorder_ms=0)
    slow_started, release, other_done = Event(), Event(), Event()
    calls, lock = [], Lock()

    def submit(payload):
        with lock:
            calls.append(payload['im']['message_id'])
        if payload['im']['message_id'] == '1':
            slow_started.set()
            if not release.wait(5):
                return 500, {'error': 'WAIT_TIMEOUT'}
            return 504, {'error': 'PARSE_OUTCOME_UNKNOWN'}
        other_done.set()
        return 200, {'turn': {'turn_no': 1}}

    jobs = SimpleNamespace(submit=submit, status=lambda *args: (504, {'status': 'unknown'}))
    engine = SimpleNamespace(tester_jobs=jobs, max_workers=2, close=lambda: None)
    live = LiveChannel(engine, queue, collectors={'src'})
    try:
        queue.admit(_record(1))
        queue.admit(_record(2, seq=2))
        live.start()
        assert slow_started.wait(2)
        queue.admit(_record(3, peer='q'))
        assert other_done.wait(2)
        assert calls == ['1', '3']
        release.set()
        for _ in range(100):
            if queue.pending_unknown():
                break
            Event().wait(0.01)
        assert len(queue.pending_unknown()) == 1
        assert queue.claim() is None
        assert calls == ['1', '3']
    finally:
        release.set()
        live.close()


@pytest.mark.parametrize('qt', [False, True])
def test_transport_preserves_both_parties_and_terminal_metadata(inbox, qt):
    sent = []
    jobs = SimpleNamespace(submit=lambda value: (sent.append(value) or (200, {'turn': {'turn_no': 1}})))
    engine = SimpleNamespace(tester_jobs=jobs, media_store=SimpleNamespace(max_bytes=100),
                             own_identity_snapshot=lambda: {'own_trader_uins': ['colleague']})
    channel = LiveChannel(engine, inbox, collectors={'src'})
    for seq in (1, 2):
        meta = dict(our_party='own', counterparty='peer', peer_org='org',
                    peer_type='type', peer_remark=str(seq))
        if qt:
            body = {'event': 'message', 'channel': 'ch', 'seq': seq, 'payload': {
                'account_id': 'a', 'state': 'DELIVERED', 'session': {'id': 'a:p', 'kind': 'private'},
                'dir': 'in' if seq == 1 else 'out', 'id': str(seq), 'ts': 1797408000,
                'text': '0', **meta,
            }}
        else:
            body = _body(seq, seq=seq, sent=seq == 2, **meta)
        assert channel.receive('src', body)[0] == 200
        channel._run(inbox.claim())
    assert sent[0]['session_id'] == sent[1]['session_id']
    assert [p['role'] for p in sent] == ['received', 'sent']
    for seq, p in enumerate(sent, 1):
        assert p['our_party'] == 'own' and p['counterparty'] == 'peer'
        assert p['source_account_id'] == 'a' and p['counterparty_id'] == 'p'
        assert p['counterparty_institution'] == 'org' and p['counterparty_type'] == 'type'
        assert p['counterparty_remark'] == str(seq)
        assert p['source_sequence'] == seq
    assert channel.receive('src', _body(3, peer='colleague'))[0] == 200
    task = inbox.claim()
    assert task['message_direction'] == 'sent'
    channel._run(task)
    assert sent[-1]['role'] == 'sent'


def test_private_config_loads_identity_and_rule_only(tmp_path):
    path = tmp_path / 'tester.env'
    path.write_text('OWN_TRADER_UINS=a\nOWN_ENABLE_TEST_MASK_ALIASES=false\n'
                    'REPO_DEAL_CONDITION_RULE=1\nKAFKA_BOOTSTRAP_SERVERS=x\n'
                    'MSG_RECEIVER_DB_PATH=x\n', encoding='utf-8')
    assert read_tester_settings(path, str.strip) == {
        'OWN_TRADER_UINS': 'a', 'OWN_ENABLE_TEST_MASK_ALIASES': 'false',
        'REPO_DEAL_CONDITION_RULE': '1',
    }


@pytest.mark.parametrize('mode', ['spot_bond', 'money_market'])
def test_failure_blocks_dependents_and_restarts_in_empty_context(tmp_path, mode):
    path = tmp_path / 'failure.sqlite3'
    queue = LiveInbox(path, 'unit', reorder_ms=0, initial_mode=mode)
    try:
        queue.admit(_record(1, seq=1))
        first = queue.claim()
        queue.finish(first['id'], 'succeeded', turn={'turn_no': 1})
        # 接收顺序和业务顺序相反。先到的后续消息同样依赖失败轮。
        queue.admit(_record(3, seq=3))
        queue.admit(_record(2, seq=2))
        failed = queue.claim()
        queue.admit(_record(4, seq=3))
        queue.admit(_record(5, seq=5, peer='q'))
        assert queue.finish(failed['id'], 'failed', error='PARSE_FAILED')
        assert queue.state()['busy'] == 1
        other = queue.claim()
        assert other['message_id'] == '5'
        assert queue.finish(other['id'], 'succeeded')
        assert queue.claim() is None
        rows = {item['message_id']: item for item in queue.events(0, 20)['events']}
        assert rows['1']['turn'] == {'turn_no': 1} and rows['2']['status'] == 'failed'
        for mid in ('3', '4'):
            assert rows[mid]['status'] == 'skipped' and rows[mid]['error'] == 'MESSAGE_PREVIOUS_FAILED'
            assert rows[mid]['turn'] is None
        assert queue.admit(_record(3, seq=3))[1]['status'] == 'skipped'
    finally:
        queue.close()
    queue = LiveInbox(path, 'unit', reorder_ms=0)
    try:
        queue.admit(_record(6, seq=6))
        resumed = queue.claim()
        assert resumed['internal_session'] != failed['internal_session']
        assert resumed['restarted_after_failure'] is True
        queue.admit(_record(7, seq=7))
        assert queue.claim() is None
        queue.finish(resumed['id'], 'succeeded')
        subsequent = queue.claim()
        assert subsequent['internal_session'] == resumed['internal_session']
        assert not subsequent.get('restarted_after_failure')
        queue.finish(subsequent['id'], 'succeeded')
        assert queue.state()['busy'] == 0
    finally:
        queue.close()


def test_failed_reference_does_not_reopen_old_session(inbox):
    inbox.admit(_record(1))
    first = inbox.claim()
    inbox.finish(first['id'], 'failed', error='PARSE_FAILED')
    inbox.admit(_record(2, seq=2))
    resumed = inbox.claim()
    inbox.finish(resumed['id'], 'succeeded')
    reply = _record(3, seq=3)
    reply['event']['reply'] = {'internal_id': first['id'], 'id': '1'}
    assert inbox.admit(reply)[1]['status'] == 'skipped'
    inbox.admit(_record(4, seq=4))
    assert inbox.claim()['internal_session'] == resumed['internal_session']
    assert inbox.claim() is None


def test_late_message_cannot_reopen_interrupted_context(inbox):
    inbox.admit(_record(10, seq=10))
    running = inbox.claim()
    inbox.admit(_record(9, seq=9))
    inbox.admit(_record(11, seq=11))
    inbox.finish(running['id'], 'failed', error='PARSE_FAILED')
    assert inbox.claim() is None
    assert inbox.admit(_record(8, seq=8))[1]['status'] == 'skipped'
    rows = {row['message_id']: row for row in inbox.events(0, 10)['events']}
    assert rows['8']['error'] == rows['9']['error'] == 'MESSAGE_OUT_OF_ORDER'
    assert rows['11']['error'] == 'MESSAGE_PREVIOUS_FAILED'
    inbox.admit(_record(12, seq=12))
    # 恢复消息已受理而尚未执行，此时旧轮到达仍不可抢占新上下文。
    inbox.admit(_record(7, seq=7))
    first = inbox.claim()
    assert first['restarted_after_failure'] and first['internal_session'] != running['internal_session']
    assert first['message_id'] == '12'
    assert inbox.claim() is None
    assert next(row for row in inbox.events(0, 10)['events'] if row['message_id'] == '7')['error'] == 'MESSAGE_OUT_OF_ORDER'
    inbox.finish(first['id'], 'succeeded')
    for version, mode in enumerate(('spot_bond', 'money_market'), 1):
        code, _ = inbox.switch({'stream_id': inbox.stream, 'operation_id': str(version),
                                'version': version, 'mode': mode})
        assert code == 200
        inbox.admit(_record(7 - version, seq=7 - version))
        independent = inbox.claim()
        assert independent['mode'] == mode and not independent.get('restarted_after_failure')
        inbox.finish(independent['id'], 'succeeded')


def test_claim_discards_late_burst_in_one_scan(inbox):
    inbox.admit(_record(100, seq=100))
    inbox.finish(inbox.claim()['id'], 'succeeded')
    for i in range(1, 65):
        inbox.admit(_record(i, seq=i))
    inbox.admit(_record(101, seq=101))
    scans = []
    inbox._db.set_trace_callback(lambda sql: scans.append(1) if 'SELECT m.* FROM live_message m' in sql else None)
    try:
        assert inbox.claim()['message_id'] == '101'
    finally:
        inbox._db.set_trace_callback(None)
    assert len(scans) <= 1
    events = inbox.events(0, 100)['events']
    assert sum(row['error'] == 'MESSAGE_OUT_OF_ORDER' for row in events) == 64
    assert len({row['seq'] for row in events}) == 66


@pytest.mark.parametrize('outcome', ['succeeded', 'reviewed', 'failed'])
def test_unknown_waits_for_original_outcome(inbox, outcome):
    inbox.admit(_record(1))
    first = inbox.claim()
    inbox.admit(_record(2, seq=2))
    inbox.finish(first['id'], 'unknown', error='PARSE_OUTCOME_UNKNOWN')
    version = inbox.events(0, 5)['events'][-1]['seq']
    assert not inbox.finish(first['id'], 'failed', expected_revision=version - 1)
    assert inbox.claim() is None
    if outcome == 'reviewed':
        assert inbox.finish(first['id'], 'failed', stage='reviewed', error='NO_RESULT_AFTER_REVIEW',
                            expected_revision=version)
    else:
        assert inbox.finish(first['id'], outcome)
    if outcome == 'failed':
        assert inbox.claim() is None
        assert inbox.events(0, 5)['events'][-1]['error'] == 'MESSAGE_PREVIOUS_FAILED'
    else:
        assert inbox.claim()['message_id'] == '2'


def test_exclusions_and_repaired_files(inbox, monkeypatch):
    now = 1700000000000
    monkeypatch.setattr('huaxia.tester_live_inbox._now', lambda: now)
    assert inbox.admit(_record(1), missing=[{}])[0] == 424
    inbox.admit(_record(2, seq=2))
    now += 900001
    first = inbox.claim()
    assert first['message_id'] == '2' and not first.get('restarted_after_failure')
    assert inbox.admit(_record(3, seq=3), missing=[{}])[0] == 424
    inbox.finish(first['id'], 'failed', error='PARSE_FAILED')
    assert inbox.admit(_record(1))[1]['error'] == 'ATTACHMENT_EXPIRED'
    assert inbox.admit(_record(3, seq=3))[1]['status'] == 'skipped'
    assert inbox.claim() is None
    inbox.admit(_record(4, seq=4))
    assert inbox.claim()['restarted_after_failure']


def test_independent_es_failure_does_not_block_next_query(tmp_path):
    queue = LiveInbox(tmp_path / 'es.sqlite3', 'unit', reorder_ms=0, initial_mode='es_fuzzy')
    try:
        queue.admit(_record(1))
        queue.admit(_record(2, seq=2))
        first = queue.claim()
        queue.finish(first['id'], 'failed', stage='es')
        assert queue.claim()['message_id'] == '2'
    finally:
        queue.close()
