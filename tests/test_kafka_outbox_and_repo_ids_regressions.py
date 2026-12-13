"""Kafka outbox 原子领取 / 资金编号 / 线上字段口径 回归测试（独立测试方编写）。

覆盖《kafka_fix_report.md》验收点 1–13，以及缺陷 6（Quebee secondaryTradeID/execID 用 sd-）、缺陷 7（PUT/PATCH 等返回 JSON 405 + X-Request-ID）。

运行条件：
- 离线用例：SQLite 文件库 / 内存模式 + 录制 transport，随时可跑。
- MySQL 用例：设置 HUAXIA_TEST_MYSQL_HOST/PORT/USER/PASSWORD/DATABASE 才跑，否则 skip。
  能 CREATE DATABASE 时在独立库 `<db>_kafka_regress` 里跑（含 schema 迁移、safe 迁移脚本）；不能时只在共享库里用唯一编号跑非破坏性用例。
- live Kafka 用例：HUAXIA_REQUIRE_LIVE_KAFKA=1 时必须可达；否则 127.0.0.1:9092（或 KAFKA_BOOTSTRAP_SERVERS）可达才跑。
只读 huaxia/ 源码，不迁就实现：断言写的是验收点与文档口径。
"""
from __future__ import annotations

from collections import Counter
import copy
from datetime import datetime, timezone
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))

from huaxia.mq_publisher import MqQueuePublisher, resolve_repo_deal_topic  # noqa: E402
from huaxia.persistence import (  # noqa: E402
    MYSQL_SCHEMA_PATH,
    SQLITE_SCHEMA_DDL,
    UnifiedRelationalStore,
    _MySQLDriver,
    _SQLiteDriver,
)

ID_RE = re.compile(r'^(QT|INQ|DL|CM|CV)-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$')
EVENT_ID_RE = re.compile(r'^mq-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}-[0-9a-f]{6}$')


def _now_ms() -> int:
    return int(time.time() * 1000)


def _iso_ms(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'


class RecordingTransport:
    """模拟 Kafka 发送：记录每次成功发送的原始字节；up=False 时抛 ConnectionError（模拟 broker 不可达）。"""

    def __init__(self, *, up: bool = True, delay_s: float = 0.0, on_send=None) -> None:
        self.up = up
        self.delay_s = delay_s
        self.on_send = on_send
        self.calls: list[tuple[str, str, bytes]] = []
        self.attempts: list[tuple[str, str, bytes]] = []
        self._lock = threading.Lock()

    def __call__(self, topic: str, key: str, raw: bytes) -> bool:
        with self._lock:
            self.attempts.append((topic, key, bytes(raw)))
        if self.on_send is not None:
            self.on_send(topic, key, raw)
        if self.delay_s:
            time.sleep(self.delay_s)
        if not self.up:
            raise ConnectionError('broker down (test)')
        with self._lock:
            self.calls.append((topic, key, bytes(raw)))
        return True

    def event_ids(self) -> Counter:
        with self._lock:
            return Counter(json.loads(raw.decode('utf-8')).get('eventId') for _, _, raw in self.calls)

    def payloads(self) -> list[tuple[str, dict]]:
        with self._lock:
            return [(t, json.loads(raw.decode('utf-8'))) for t, _, raw in self.calls]


def make_item(tag: str, i: int, *, topic: str = 'huaxia.repo.quote', session: str | None = None, send_ms: int | None = None) -> dict:
    mq_id = f'mq-{tag}-{i:04d}'
    sid = session or f'regress-{tag}'
    st_ms = send_ms if send_ms is not None else 1_796_000_000_000 + i
    payload = {
        'eventId': mq_id,
        'eventType': 'quote.created',
        'eventTime': '2026-12-10T09:00:00+08:00',
        'sendTime': '2026-12-10T09:00:00+08:00',
        'sessionId': sid,
        'messageId': f'm{i}',
        'replyToMessageId': '',
        'data': {'quoteId': f'QT-REGRESS-{i}', 'version': 1, 'blob': '华夏' * 8},
    }
    pj = json.dumps(payload, ensure_ascii=False)
    return {
        'mq_message_id': mq_id,
        'topic': topic,
        'route': 'repo_quote',
        'domain': 'money_market',
        'parser_service': 'repo_parser',
        'partition_key': f'money_market::{sid}',
        'message_id': f'm{i}',
        'send_time_ms': st_ms,
        'payload': payload,
        'payload_json': pj,
        'payload_sha256': hashlib.sha256(pj.encode('utf-8')).hexdigest(),
    }


def enqueue(pub: MqQueuePublisher, items: list[dict], session: str) -> list[dict]:
    return pub.enqueue_prebuilt_messages(domain='money_market', session_id=session, session_epoch='', turn_no=1, mq_messages=items)


def raw_row(store: UnifiedRelationalStore, mq_id: str) -> dict | None:
    with store._driver.transaction(write=False) as cur:
        cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id=?', (mq_id,))
        return cur.fetchone()


def rows_like(store: UnifiedRelationalStore, prefix: str) -> list[dict]:
    with store._driver.transaction(write=False) as cur:
        cur.execute('SELECT * FROM hx_mq_outbox WHERE mq_message_id LIKE ? ORDER BY mq_message_id', (prefix + '%',))
        return cur.fetchall()


def outbox_rec(tag: str, i: int, *, status: str, claim_token: str | None = None, lease_until_ms: int = 0,
               updated_at: str | None = None, next_retry_at_ms: int = 0, attempts: int = 0) -> dict:
    it = make_item(tag, i)
    now_s = _iso_ms(_now_ms())
    return {
        **it,
        'event_id': it['mq_message_id'],
        'session_id': f'regress-{tag}',
        'session_epoch': '',
        'turn_no': 1,
        'status': status,
        'attempts': attempts,
        'max_attempts': 8,
        'next_retry_at_ms': next_retry_at_ms,
        'last_error': None,
        'created_at': now_s,
        'published_at': None,
        'updated_at': updated_at or now_s,
        'lease_until_ms': lease_until_ms,
        'claim_token': claim_token,
    }


def concurrent_drain(pubs: list[MqQueuePublisher], *, threads_per_pub: int, until, timeout_s: float = 60.0) -> int:
    stop = threading.Event()
    calls = Counter()
    errors: list[BaseException] = []

    def _loop(p: MqQueuePublisher, name: str) -> None:
        while not stop.is_set():
            try:
                p.drain(max_items=50, include_stats=False)
                calls[name] += 1
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
                return

    ths = []
    for pi, p in enumerate(pubs):
        for ti in range(threads_per_pub):
            t = threading.Thread(target=_loop, args=(p, f'{pi}-{ti}'), daemon=True)
            ths.append(t)
            t.start()
    deadline = time.time() + timeout_s
    while time.time() < deadline and not until():
        time.sleep(0.05)
    time.sleep(0.4)  # 让各线程在“全部 published”之后再空转几轮
    stop.set()
    for t in ths:
        t.join(timeout=30)
    if errors:
        raise errors[0]
    return sum(calls.values())


# ======================================================================================
# 13. topic 解析
# ======================================================================================


class RepoDealTopicResolutionTests(unittest.TestCase):
    """验收点 13：MQ_TOPIC_REPO / MQ_TOPIC_REPO_DEAL 解析三处一致，huaxia.parse.* 一律忽略。"""

    CASES = (
        ({}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO': 'huaxia.parse.repo'}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO': 'huaxia.parse.bond'}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO': 'legacy.repo.deal'}, 'legacy.repo.deal'),
        ({'MQ_TOPIC_REPO': 'legacy.repo.deal', 'MQ_TOPIC_REPO_DEAL': 'explicit.repo.deal'}, 'explicit.repo.deal'),
        ({'MQ_TOPIC_REPO': 'legacy.repo.deal', 'MQ_TOPIC_REPO_DEAL': 'huaxia.parse.repo'}, 'legacy.repo.deal'),
        ({'MQ_TOPIC_REPO_DEAL': 'huaxia.parse.repo'}, 'huaxia.repo.deal'),
    )

    def test_three_resolvers_agree(self) -> None:
        from huaxia.repo_parser.mq_format import get_configured_repo_topics
        from huaxia.ws_hub import MqWebSocketStreamHub

        for env_c, exp in self.CASES:
            clean = {k: v for k, v in os.environ.items() if k not in ('MQ_TOPIC_REPO', 'MQ_TOPIC_REPO_DEAL')}
            with self.subTest(env=env_c), patch.dict(os.environ, {**clean, **env_c}, clear=True):
                self.assertEqual(resolve_repo_deal_topic(), exp)
                self.assertEqual(get_configured_repo_topics()['deal'], exp)
                self.assertEqual(MqQueuePublisher().stats_snapshot()['topics']['repo_deal'], exp)
                hub = MqWebSocketStreamHub(kafka_bootstrap_servers='', auto_start_consumer=False)
                self.assertIn(exp, hub.topics)
                self.assertFalse(any(t.startswith('huaxia.parse.') for t in hub.topics), hub.topics)
                self.assertEqual(get_configured_repo_topics(env_c)['deal'], exp)


# ======================================================================================
# 1–5, 8. outbox CAS（SQLite 文件库）
# ======================================================================================


class OutboxCasSqliteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix='hx-outbox-cas-', ignore_cleanup_errors=True)
        self.addCleanup(self.tmp.cleanup)
        self.db = Path(self.tmp.name) / 'outbox.sqlite3'
        self.store = UnifiedRelationalStore.from_sqlite(self.db)
        self.addCleanup(self.store.close)
        self.tag = uuid.uuid4().hex[:8]

    def _pub(self, transport, store=None, **kw) -> MqQueuePublisher:
        kw.setdefault('retry_base_ms', 100)
        kw.setdefault('claim_lease_ms', 60_000)
        return MqQueuePublisher(db_store=store or self.store, transport=transport, **kw)

    # ---- 1 ----
    def test_01_concurrent_drain_exactly_once_multi_store_instances(self) -> None:
        n = 40
        down = RecordingTransport(up=False)
        recs = enqueue(self._pub(down), [make_item(self.tag, i) for i in range(n)], f'regress-{self.tag}')
        self.assertEqual({r['status'] for r in recs}, {'retry_pending'})
        self.assertEqual(len(down.calls), 0)
        time.sleep(0.25)  # 过退避期
        up = RecordingTransport(up=True, delay_s=0.002)
        stores = [UnifiedRelationalStore.from_sqlite(self.db) for _ in range(3)]
        for s in stores:
            self.addCleanup(s.close)
        pubs = [self._pub(up, store=s) for s in stores]

        def _all_published() -> bool:
            return all(r['status'] == 'published' for r in rows_like(self.store, f'mq-{self.tag}-'))

        n_calls = concurrent_drain(pubs, threads_per_pub=3, until=_all_published)
        self.assertGreater(n_calls, 9)
        ids = up.event_ids()
        self.assertEqual(set(ids), {f'mq-{self.tag}-{i:04d}' for i in range(n)})
        self.assertEqual({k: v for k, v in ids.items() if v != 1}, {}, 'each mq_message_id must be sent exactly once')
        rows = rows_like(self.store, f'mq-{self.tag}-')
        self.assertTrue(all(r['status'] == 'published' and int(r['lease_until_ms'] or 0) == 0 and r['claim_token'] is None for r in rows))
        for p in pubs:
            self.assertEqual(p.drain(max_items=500, include_stats=False)['drained'], 0)

    # ---- 2 ----
    def test_02_pending_within_lease_not_resent_until_expiry(self) -> None:
        t = RecordingTransport()
        pub = self._pub(t)
        now = _now_ms()
        rec = outbox_rec(self.tag, 1, status='pending', claim_token='tok-A', lease_until_ms=now + 60_000)
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(rec))
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 0)
        enqueue(pub, [make_item(self.tag, 1)], f'regress-{self.tag}')  # 同一 id 再次入队
        self.assertEqual(len(t.calls), 0, 'pending row inside lease must not be re-sent by drain or re-enqueue')
        self.assertEqual(raw_row(self.store, rec['mq_message_id'])['claim_token'], 'tok-A')
        with self.store._driver.transaction(write=True) as cur:
            cur.execute('UPDATE hx_mq_outbox SET lease_until_ms=? WHERE mq_message_id=?', (now - 1, rec['mq_message_id']))
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 1)
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 0)
        self.assertEqual(t.event_ids()[rec['mq_message_id']], 1)
        self.assertEqual(raw_row(self.store, rec['mq_message_id'])['status'], 'published')

    def test_02b_legacy_pending_rows_use_updated_at_against_lease(self) -> None:
        t = RecordingTransport()
        pub = self._pub(t)
        fresh = outbox_rec(self.tag, 2, status='pending', updated_at=_iso_ms(_now_ms()))
        stale = outbox_rec(self.tag, 3, status='pending', updated_at=_iso_ms(_now_ms() - 120_000))
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(fresh))
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(stale))
        for r in (fresh, stale):
            row = raw_row(self.store, r['mq_message_id'])
            self.assertEqual((int(row['lease_until_ms']), row['claim_token']), (0, None))
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 1)
        self.assertEqual(dict(t.event_ids()), {stale['mq_message_id']: 1})
        self.assertEqual(raw_row(self.store, fresh['mq_message_id'])['status'], 'pending')

    # ---- 3 ----
    def test_03_cas_write_back_and_retry_by_id(self) -> None:
        t = RecordingTransport()
        pub = self._pub(t)
        rec = outbox_rec(self.tag, 4, status='retry_pending', next_retry_at_ms=0)
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(rec))
        got = self.store.claim_mq_outbox_record(rec['mq_message_id'], lease_ms=60_000)
        self.assertIsNotNone(got)
        tok = got['claim_token']
        self.assertEqual(raw_row(self.store, rec['mq_message_id'])['status'], 'sending')
        self.assertIsNone(self.store.claim_mq_outbox_record(rec['mq_message_id'], lease_ms=60_000), 'held lease must not be claimable')
        before = raw_row(self.store, rec['mq_message_id'])
        done = {**got, 'status': 'published', 'attempts': 1, 'published_at': _iso_ms(_now_ms()), 'kafka_partition': 0, 'kafka_offset': 7}
        self.assertFalse(self.store.finish_mq_outbox_delivery(done, claim_token='stale-token'))
        self.assertEqual(raw_row(self.store, rec['mq_message_id']), before, 'stale token write-back must not change the row')
        self.assertTrue(self.store.finish_mq_outbox_delivery(done, claim_token=tok))
        after = raw_row(self.store, rec['mq_message_id'])
        self.assertEqual((after['status'], int(after['lease_until_ms']), after['claim_token']), ('published', 0, None))
        self.assertFalse(self.store.finish_mq_outbox_delivery({**done, 'status': 'retry_pending'}, claim_token=tok), 'write-back after publish must be rejected')
        self.assertEqual(raw_row(self.store, rec['mq_message_id'])['status'], 'published')
        self.assertIsNone(self.store.claim_mq_outbox_record(rec['mq_message_id'], lease_ms=60_000))
        pub.retry_by_id(rec['mq_message_id'])
        self.assertEqual(len(t.calls), 0, 'retry_by_id must not re-send a published row')

        dl = outbox_rec(self.tag, 5, status='dead_letter', attempts=8)
        far = outbox_rec(self.tag, 6, status='retry_pending', next_retry_at_ms=_now_ms() + 3_600_000, attempts=1)
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(dl))
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(far))
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 0, 'drain must respect backoff and skip dead_letter')
        self.assertEqual(pub.retry_by_id(dl['mq_message_id'])['status'], 'published')
        self.assertEqual(pub.retry_by_id(far['mq_message_id'])['status'], 'published')
        self.assertEqual(dict(t.event_ids()), {dl['mq_message_id']: 1, far['mq_message_id']: 1})

    # ---- 4 ----
    def test_04_publish_before_persist_kept(self) -> None:
        seen_status: list[str] = []
        store = self.store

        def _peek(_topic, _key, raw):
            mid = json.loads(raw.decode('utf-8'))['eventId']
            row = store.get_mq_outbox_record(mid)
            seen_status.append(row['status'] if row else 'MISSING')

        t = RecordingTransport(on_send=_peek)
        pub = self._pub(t)
        enqueue(pub, [make_item(self.tag, 10)], f'regress-{self.tag}')
        self.assertEqual(seen_status, ['pending'], 'row must already be persisted (pending) when transport is called')
        self.assertEqual(raw_row(store, f'mq-{self.tag}-0010')['status'], 'published')

        t2 = RecordingTransport()
        pub2 = self._pub(t2)
        with patch.object(store, 'insert_mq_outbox_record_if_absent', side_effect=RuntimeError('db down')):
            with self.assertRaises(RuntimeError):
                enqueue(pub2, [make_item(self.tag, 11)], f'regress-{self.tag}')
        self.assertEqual(len(t2.attempts), 0, 'persist failure must not send')
        self.assertIsNone(raw_row(store, f'mq-{self.tag}-0011'))
        enqueue(pub2, [make_item(self.tag, 11)], f'regress-{self.tag}')
        self.assertEqual(t2.event_ids()[f'mq-{self.tag}-0011'], 1)

    def test_04b_broker_down_then_recovery_bytes_identical(self) -> None:
        down = RecordingTransport(up=False)
        item = make_item(self.tag, 12, send_ms=1_796_111_111_111)
        recs = enqueue(self._pub(down), [item], f'regress-{self.tag}')
        self.assertEqual(recs[0]['status'], 'retry_pending')
        row = raw_row(self.store, item['mq_message_id'])
        self.assertEqual(row['status'], 'retry_pending')
        self.assertIn('broker down', str(row['last_error']))
        first_bytes = down.attempts[0][2]
        time.sleep(0.25)
        up = RecordingTransport()
        pub = self._pub(up)
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 1)
        self.assertEqual(pub.drain(max_items=50, include_stats=False)['drained'], 0)
        self.assertEqual(len(up.calls), 1)
        self.assertEqual(up.calls[0][2], first_bytes)
        self.assertEqual(hashlib.sha256(up.calls[0][2]).hexdigest(), item['payload_sha256'])
        row2 = raw_row(self.store, item['mq_message_id'])
        self.assertEqual((row2['status'], int(row2['send_time_ms'])), ('published', 1_796_111_111_111))

    def test_04c_raw_message_dedup_not_polluted_by_persist_failure(self) -> None:
        from huaxia.msg_receiver_service import SessionEngineHub, ThreeRouteDownstreamPusher

        t = RecordingTransport()
        pub = self._pub(t)
        hub = SessionEngineHub(engine_mode='dsl', max_workers=2, pusher=ThreeRouteDownstreamPusher(timeout=2),
                               db_store=self.store, mq_publisher=pub)
        self.addCleanup(hub.close)
        sid = f'10001:private:{self.tag}'
        ev = {'post_type': 'message', 'message_type': 'private', 'self_id': '10001', 'message_id': f'raw-{self.tag}',
              'message_seq': 1, 'time': 1796866200, 'user_id': self.tag, 'message': [{'type': 'text', 'data': {'text': '出7D 1.58%'}}]}
        with patch.object(self.store, 'insert_mq_outbox_record_if_absent', side_effect=RuntimeError('db down')):
            with self.assertRaises(RuntimeError):
                hub.emit_repo_raw_message_once(ev, session_id=sid, seq_hint=1)
        self.assertEqual(len(t.attempts), 0)
        out = hub.emit_repo_raw_message_once(ev, session_id=sid, seq_hint=1)
        self.assertEqual(len(out), 1)
        self.assertEqual(hub.emit_repo_raw_message_once(ev, session_id=sid, seq_hint=1), [])
        self.assertEqual(len(t.calls), 1)
        self.assertEqual(json.loads(t.calls[0][2])['eventType'], 'message.created')

    # ---- 5 ----
    def test_05_insert_if_absent(self) -> None:
        rec = outbox_rec(self.tag, 20, status='pending', claim_token='tok-1', lease_until_ms=_now_ms() + 60_000)
        self.assertTrue(self.store.insert_mq_outbox_record_if_absent(rec))
        before = raw_row(self.store, rec['mq_message_id'])
        dup = {**rec, 'status': 'published', 'claim_token': 'tok-2', 'payload_json': '{"x":1}', 'payload_sha256': '0' * 64, 'attempts': 5}
        self.assertFalse(self.store.insert_mq_outbox_record_if_absent(dup))
        self.assertEqual(raw_row(self.store, rec['mq_message_id']), before)

    # ---- 8 ----
    def test_08_background_drain_from_env(self) -> None:
        down = RecordingTransport(up=False)
        n = 7
        enqueue(self._pub(down), [make_item(self.tag, 30 + i) for i in range(n)], f'regress-{self.tag}')
        up = RecordingTransport()
        pub = self._pub(up)
        self.assertFalse(pub.start_background_drain_from_env({'MQ_OUTBOX_RETRY_INTERVAL_S': '0'}))
        self.assertFalse(pub.background_drain_running())
        self.assertTrue(pub.start_background_drain_from_env({'MQ_OUTBOX_RETRY_INTERVAL_S': '0.2', 'MQ_OUTBOX_RETRY_BATCH': '2'}))
        self.assertTrue(pub.background_drain_running())
        deadline = time.time() + 15
        while time.time() < deadline and len(up.calls) < n:
            time.sleep(0.1)
        time.sleep(0.6)
        t0 = time.time()
        pub.stop_background_drain()
        self.assertLess(time.time() - t0, 5.0)
        self.assertFalse(pub.background_drain_running())
        ids = up.event_ids()
        self.assertEqual(len(ids), n)
        self.assertTrue(all(v == 1 for v in ids.values()), ids)
        self.assertTrue(all(r['status'] == 'published' for r in rows_like(self.store, f'mq-{self.tag}-')))

    def test_08b_hub_starts_and_stops_background_drain(self) -> None:
        from huaxia.msg_receiver_service import SessionEngineHub, ThreeRouteDownstreamPusher

        with patch.dict(os.environ, {'MQ_OUTBOX_RETRY_INTERVAL_S': '0.2'}):
            pub_on = self._pub(RecordingTransport())
            st_on = UnifiedRelationalStore.from_sqlite(self.db)  # hub.close() 会关闭其 db_store，每个 hub 用独立连接
            hub_on = SessionEngineHub(engine_mode='dsl', max_workers=2, pusher=ThreeRouteDownstreamPusher(timeout=2),
                                      db_store=st_on, mq_publisher=pub_on, start_background_workers=True)
            try:
                self.assertTrue(pub_on.background_drain_running())
            finally:
                hub_on.close()
            self.assertFalse(pub_on.background_drain_running())
            pub_off = self._pub(RecordingTransport())
            st_off = UnifiedRelationalStore.from_sqlite(self.db)
            hub_off = SessionEngineHub(engine_mode='dsl', max_workers=2, pusher=ThreeRouteDownstreamPusher(timeout=2),
                                       db_store=st_off, mq_publisher=pub_off, start_background_workers=False)
            self.addCleanup(hub_off.close)
            self.assertFalse(pub_off.background_drain_running())

    def test_08c_memory_mode_concurrent_drain_no_duplicates(self) -> None:
        down = RecordingTransport(up=False)
        pub = MqQueuePublisher(transport=down, retry_base_ms=100, claim_lease_ms=60_000)
        enqueue(pub, [make_item(self.tag, 40 + i) for i in range(20)], f'regress-{self.tag}')
        time.sleep(0.25)
        up = RecordingTransport(delay_s=0.002)
        pub.transport = up
        concurrent_drain([pub], threads_per_pub=4, until=lambda: len(up.calls) >= 20, timeout_s=30)
        ids = up.event_ids()
        self.assertEqual(len(ids), 20)
        self.assertTrue(all(v == 1 for v in ids.values()), ids)


# ======================================================================================
# 6, 7. schema 迁移与 MySQL 方言
# ======================================================================================


def _old_outbox_ddl(full_ddl: str) -> str:
    m = re.search(r'CREATE TABLE IF NOT EXISTS hx_mq_outbox \((.*?)\)\s*(ENGINE[^;]*)?;', full_ddl, re.S)
    assert m, 'hx_mq_outbox DDL not found'
    body = '\n'.join(ln for ln in m.group(1).splitlines() if 'lease_until_ms' not in ln and 'claim_token' not in ln)
    body = re.sub(r',\s*$', '', body.rstrip())
    tail = (' ' + m.group(2)) if m.group(2) else ''
    return f'CREATE TABLE hx_mq_outbox ({body}\n){tail}'


class SchemaMigrationSqliteTests(unittest.TestCase):
    def test_06_old_table_gets_columns_and_fresh_db_has_them(self) -> None:
        with tempfile.TemporaryDirectory(prefix='hx-mig-', ignore_cleanup_errors=True) as td:
            p = Path(td) / 'old.sqlite3'
            import sqlite3

            con = sqlite3.connect(str(p))
            con.executescript(_old_outbox_ddl(SQLITE_SCHEMA_DDL))
            cols0 = {r[1] for r in con.execute('PRAGMA table_info(hx_mq_outbox)')}
            self.assertNotIn('lease_until_ms', cols0)
            con.execute(
                "INSERT INTO hx_mq_outbox (mq_message_id, event_id, topic, route, parser_service, domain, session_id, session_epoch, "
                "turn_no, message_id, partition_key, send_time_ms, payload_json, payload_sha256, status, attempts, max_attempts, "
                "next_retry_at_ms, created_at, updated_at) VALUES ('mq-old-1','mq-old-1','huaxia.repo.quote','repo_quote','repo_parser',"
                "'money_market','s','',1,'m','k',1,'{}','x','pending',0,8,0,'2020-01-01T00:00:00.000Z','2020-01-01T00:00:00.000Z')"
            )
            con.commit()
            con.close()
            st = UnifiedRelationalStore.from_sqlite(p)
            try:
                with st._driver.transaction(write=False) as cur:
                    cur.execute('PRAGMA table_info(hx_mq_outbox)')
                    cols = {r['name'] for r in cur.fetchall()}
                self.assertTrue({'lease_until_ms', 'claim_token'} <= cols)
                row = raw_row(st, 'mq-old-1')
                self.assertEqual((int(row['lease_until_ms']), row['claim_token']), (0, None))
                # 老 pending 行 updated_at 早于租约 -> 可被领取
                self.assertIsNotNone(st.claim_mq_outbox_record('mq-old-1', lease_ms=60_000, force=False))
            finally:
                st.close()
            fresh = UnifiedRelationalStore.from_sqlite(Path(td) / 'fresh.sqlite3')
            try:
                with fresh._driver.transaction(write=False) as cur:
                    cur.execute('PRAGMA table_info(hx_mq_outbox)')
                    cols = {r['name'] for r in cur.fetchall()}
                self.assertTrue({'lease_until_ms', 'claim_token'} <= cols)
            finally:
                fresh.close()

    def test_06b_schema_files_declare_columns(self) -> None:
        for p in (MYSQL_SCHEMA_PATH, ROOT / 'deploy' / 'scaffolding' / 'schema.migrate.safe.mysql.sql'):
            txt = Path(p).read_text(encoding='utf-8')
            block = re.search(r'CREATE TABLE IF NOT EXISTS hx_mq_outbox \((.*?)\)\s*ENGINE', txt, re.S)
            self.assertIsNotNone(block, p)
            self.assertIn('lease_until_ms', block.group(1), p)
            self.assertIn('claim_token', block.group(1), p)


class _FakeCursor:
    def __init__(self, ver: str) -> None:
        self.ver = ver

    def execute(self, sql, params=None):
        self.sql = sql

    def fetchone(self):
        return {'ver': self.ver}

    def fetchall(self):
        return []

    def close(self):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class _FakeConn:
    def __init__(self, ver: str) -> None:
        self.ver = ver

    def cursor(self):
        return _FakeCursor(self.ver)

    def ping(self, *_a):
        pass

    def close(self):
        pass


class MysqlDialectSuffixTests(unittest.TestCase):
    def test_07_for_update_skip_locked_suffix(self) -> None:
        cases = (
            ('8.0.36', 'auto', ' FOR UPDATE SKIP LOCKED'),
            ('8.0.1', 'auto', ' FOR UPDATE SKIP LOCKED'),
            ('8.4.3', 'auto', ' FOR UPDATE SKIP LOCKED'),
            ('8.0.0', 'auto', ' FOR UPDATE'),
            ('5.7.44-log', 'auto', ' FOR UPDATE'),
            ('10.6.12-MariaDB', 'auto', ' FOR UPDATE'),
            ('5.7.25-TiDB-v7.1.0', 'auto', ' FOR UPDATE'),
            ('8.0.36', 'legacy', ' FOR UPDATE'),
            ('8.0.36', 'mariadb', ' FOR UPDATE'),
            ('8.0.36', '5.7', ' FOR UPDATE'),
        )
        for ver, mode, exp in cases:
            with self.subTest(ver=ver, mode=mode):
                drv = _MySQLDriver({}, connection_factory=lambda v=ver: _FakeConn(v), compat_mode=mode)
                self.assertEqual(drv.for_update_skip_locked_suffix(), exp)
        self.assertEqual(_SQLiteDriver(':memory:').for_update_skip_locked_suffix(), '')


# ======================================================================================
# MySQL live（1, 5, 6, 7）
# ======================================================================================


def _mysql_opts(database: str | None = None) -> dict | None:
    host = (os.environ.get('HUAXIA_TEST_MYSQL_HOST') or '').strip()
    if not host:
        return None
    return {
        'host': host,
        'port': int(os.environ.get('HUAXIA_TEST_MYSQL_PORT') or '3306'),
        'user': (os.environ.get('HUAXIA_TEST_MYSQL_USER') or 'huaxia').strip(),
        'password': (os.environ.get('HUAXIA_TEST_MYSQL_PASSWORD') or '').strip(),
        'database': database or (os.environ.get('HUAXIA_TEST_MYSQL_DATABASE') or 'huaxia_parse').strip(),
        'charset': 'utf8mb4',
        'autocommit': True,
        'connect_timeout': 10,
        'read_timeout': 45,
        'write_timeout': 45,
        'init_command': 'SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED',
    }


def _split_mysql_script(text: str) -> list[str]:
    """支持 `DELIMITER $$` 的简易 MySQL 脚本切分（用于执行 safe 迁移脚本）。"""
    stmts: list[str] = []
    delim = ';'
    buf: list[str] = []
    for ln in text.splitlines():
        s = ln.strip()
        if s.upper().startswith('DELIMITER '):
            delim = s.split(None, 1)[1]
            continue
        if s.startswith('--') and not buf:
            continue
        buf.append(ln)
        if s.endswith(delim):
            stmt = '\n'.join(buf).rstrip()
            stmt = stmt[: len(stmt) - len(delim)].strip()
            if stmt:
                stmts.append(stmt)
            buf = []
    tail = '\n'.join(buf).strip()
    if tail:
        stmts.append(tail)
    return stmts


@unittest.skipUnless(_mysql_opts(), 'HUAXIA_TEST_MYSQL_HOST not set; skipping live MySQL outbox CAS tests')
class OutboxCasMysqlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        try:
            cls.pymysql = importlib.import_module('pymysql')
        except ImportError:
            raise unittest.SkipTest('pymysql not installed')
        base = _mysql_opts()
        cls.base_db = base['database']
        cls.iso_db = f"{cls.base_db}_kafka_regress"
        cls.isolated = False
        try:
            adm = cls.pymysql.connect(**{k: v for k, v in base.items() if k != 'init_command'})
            with adm.cursor() as cur:
                cur.execute(f'DROP DATABASE IF EXISTS `{cls.iso_db}`')
                cur.execute(f'CREATE DATABASE `{cls.iso_db}` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin')
            adm.close()
            cls.isolated = True
        except Exception:  # noqa: BLE001 - 无建库权限：退回共享库，只跑非破坏性用例
            cls.isolated = False
        cls.db_name = cls.iso_db if cls.isolated else cls.base_db

    @classmethod
    def tearDownClass(cls) -> None:
        if getattr(cls, 'isolated', False):
            try:
                adm = cls.pymysql.connect(**{k: v for k, v in _mysql_opts().items() if k != 'init_command'})
                with adm.cursor() as cur:
                    cur.execute(f'DROP DATABASE IF EXISTS `{cls.iso_db}`')
                adm.close()
            except Exception:  # noqa: BLE001
                pass

    def _store(self) -> UnifiedRelationalStore:
        st = UnifiedRelationalStore.from_mysql(_mysql_opts(self.db_name), pool_size=6, auto_init=True)
        self.addCleanup(st.close)
        return st

    def test_mysql_01_concurrent_drain_exactly_once(self) -> None:
        tag = 'my' + uuid.uuid4().hex[:8]
        st0 = self._store()
        down = RecordingTransport(up=False)
        n = 24
        recs = enqueue(MqQueuePublisher(db_store=st0, transport=down, retry_base_ms=100, claim_lease_ms=60_000),
                       [make_item(tag, i) for i in range(n)], f'regress-{tag}')
        self.assertEqual({r['status'] for r in recs}, {'retry_pending'})
        time.sleep(0.3)
        up = RecordingTransport(delay_s=0.002)

        class _OnlyMine(RecordingTransport):
            """共享库里可能有别的用例遗留的 retry_pending 行：拒发非本用例的报文（它们仍回到 retry_pending），只统计本用例。"""

            def __call__(self, topic, key, raw):
                if f'mq-{tag}-' not in raw.decode('utf-8', 'replace'):
                    raise ConnectionError('foreign row (not this test)')
                return super().__call__(topic, key, raw)

        up = _OnlyMine(delay_s=0.002)
        pubs = [MqQueuePublisher(db_store=self._store(), transport=up, retry_base_ms=100, claim_lease_ms=60_000) for _ in range(3)]
        concurrent_drain(pubs, threads_per_pub=3,
                         until=lambda: all(r['status'] == 'published' for r in rows_like(st0, f'mq-{tag}-')), timeout_s=90)
        ids = up.event_ids()
        self.assertEqual(set(ids), {f'mq-{tag}-{i:04d}' for i in range(n)})
        self.assertEqual({k: v for k, v in ids.items() if v != 1}, {})
        rows = rows_like(st0, f'mq-{tag}-')
        self.assertTrue(all(r['status'] == 'published' and int(r['lease_until_ms'] or 0) == 0 and r['claim_token'] is None for r in rows))
        self.assertEqual(pubs[0].drain(max_items=500, include_stats=False)['drained'], 0)

    def test_mysql_05_insert_if_absent(self) -> None:
        tag = 'my' + uuid.uuid4().hex[:8]
        st = self._store()
        rec = outbox_rec(tag, 1, status='pending', claim_token='tok-1', lease_until_ms=_now_ms() + 60_000)
        self.assertTrue(st.insert_mq_outbox_record_if_absent(rec))
        before = raw_row(st, rec['mq_message_id'])
        self.assertFalse(st.insert_mq_outbox_record_if_absent({**rec, 'status': 'published', 'claim_token': 'tok-2'}))
        self.assertEqual(raw_row(st, rec['mq_message_id']), before)

    def test_mysql_07_native_mysql8_uses_skip_locked(self) -> None:
        st = self._store()
        ver = st._driver.server_version or ''
        if not ver.startswith('8.') or 'mariadb' in ver.lower():
            self.skipTest(f'not native MySQL 8: {ver}')
        if st._driver.compat_mode not in ('auto', '', '8', '8.0'):
            self.skipTest(f'compat_mode={st._driver.compat_mode}')
        self.assertEqual(st._driver.for_update_skip_locked_suffix(), ' FOR UPDATE SKIP LOCKED')

    def test_mysql_06_migration_and_safe_script_idempotent(self) -> None:
        if not self.isolated:
            self.skipTest('no CREATE DATABASE privilege; migration test needs an isolated database')
        conn = self.pymysql.connect(**{k: v for k, v in _mysql_opts(self.db_name).items() if k != 'init_command'})
        try:
            with conn.cursor() as cur:
                cur.execute('DROP TABLE IF EXISTS hx_mq_outbox')
                cur.execute(_old_outbox_ddl(Path(MYSQL_SCHEMA_PATH).read_text(encoding='utf-8')))
                cur.execute('SHOW COLUMNS FROM hx_mq_outbox')
                self.assertNotIn('lease_until_ms', {r[0] for r in cur.fetchall()})
        finally:
            conn.close()
        st = self._store()
        with st._driver.transaction(write=False) as cur:
            cur.execute('SHOW COLUMNS FROM hx_mq_outbox')
            cols = {(r.get('Field') if isinstance(r, dict) else r[0]) for r in cur.fetchall()}
        self.assertTrue({'lease_until_ms', 'claim_token'} <= cols, cols)
        # safe 迁移脚本：老表再降级一次 -> 执行两遍都成功且补齐两列
        conn = self.pymysql.connect(**{k: v for k, v in _mysql_opts(self.db_name).items() if k != 'init_command'})
        try:
            with conn.cursor() as cur:
                cur.execute('ALTER TABLE hx_mq_outbox DROP COLUMN lease_until_ms, DROP COLUMN claim_token')
            script = (ROOT / 'deploy' / 'scaffolding' / 'schema.migrate.safe.mysql.sql').read_text(encoding='utf-8')
            for _round in range(2):
                with conn.cursor() as cur:
                    for stmt in _split_mysql_script(script):
                        try:
                            cur.execute(stmt)
                        except self.pymysql.err.OperationalError as exc:
                            if exc.args and exc.args[0] in (1044, 1227, 1419):  # 无 CREATE ROUTINE / SUPER 权限
                                self.skipTest(f'no privilege to run safe migration script: {exc.args[0]}')
                            raise
                        try:
                            cur.fetchall()
                        except Exception:  # noqa: BLE001
                            pass
            with conn.cursor() as cur:
                cur.execute('SHOW COLUMNS FROM hx_mq_outbox')
                cols2 = {r[0] for r in cur.fetchall()}
            self.assertTrue({'lease_until_ms', 'claim_token'} <= cols2, cols2)
        finally:
            conn.close()


# ======================================================================================
# 9–12. 资金编号 / eventId / version / messageId（repo_parser 与 IM 路径）
# ======================================================================================

M1_DIALOG = [
    ('LC_M01_QT', '2026-12-10T09:10:00+08:00', 'received', '出7D 1.58% 单笔5000万起 押利率债', None),
    ('LC_M01B_QT_UPD', '2026-12-10T09:11:00+08:00', 'received', '出7D 1.56% 单笔5000万起 押利率债', None),
    ('LC_M02_INQ_OPEN', '2026-12-10T09:12:00+08:00', 'sent', '我方借7D', 'LC_M01_QT'),
    ('LC_M03_INQ_UPD', '2026-12-10T09:14:00+08:00', 'sent', '这笔借7D做5000万，1.55%可以吗？', None),
    ('LC_M04_CM', '2026-12-10T09:15:00+08:00', 'sent', '押券清单看下：\n1105001\n1680102', None),
    ('LC_M05_CV', '2026-12-10T09:16:00+08:00', 'received', '1105001可以押95折，1680102待核验', 'LC_M04_CM'),
    ('LC_M06_DEAL_OK', '2026-12-10T09:18:00+08:00', 'received', '好的，成交', None),
    ('LC_M07_DEAL_PROD', '2026-12-10T09:20:00+08:00', 'sent', '上面这笔本方户用汇盈2号，发海通证券的优得利短债', None),
    ('LC_M08_DEAL_CANCEL', '2026-12-10T09:22:00+08:00', 'sent', '不好意思，这笔7D取消，不做了', None),
]

BIZ_ID_KEYS = ('quoteId', 'inquiryId', 'dealId', 'matchId', 'verifyId')


def _biz_ids(items: list[dict]) -> set[str]:
    out = set()
    for it in items:
        d = (it.get('payload') or {}).get('data') or {}
        for k in BIZ_ID_KEYS:
            if d.get(k):
                out.add(str(d[k]))
    return out


class RepoIdsVersionAndWireTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from huaxia.es_sync_fuzzy import EsFuzzyService
        from huaxia.repo_parser.pipeline import RepoPipeline

        cls.fuzzy = EsFuzzyService(sync_dir=ROOT / 'datasets' / 'es_sync_samples')
        cls.RepoPipeline = RepoPipeline

    def setUp(self) -> None:
        p = patch.dict(os.environ, {'REPO_DEAL_CONDITION_RULE': 'oral_required', 'MSG_RECEIVER_PUBLIC_ONLY': '0'})
        p.start()
        self.addCleanup(p.stop)  # patch.dict 停止时整体还原 os.environ
        for k in ('MQ_TOPIC_REPO', 'MQ_TOPIC_REPO_DEAL'):
            os.environ.pop(k, None)

    def _run(self, sid: str, dialog=M1_DIALOG, *, epoch: str = '', state: dict | None = None, history: list | None = None):
        rp = self.RepoPipeline(fuzzy_service=self.fuzzy, money_mode='dsl')
        st = copy.deepcopy(state or {})
        hist = list(history or [])
        per_msg: list[tuple[str, list[dict]]] = []
        for mid, t, direction, text, reply in dialog:
            m = {
                'message_id': mid,
                'conversation_id': sid,
                'message_time': t,
                'message_direction': direction,
                'our_trader_name': '华夏资金交易员',
                'counterparty_name': '海通证券',
                'sender_name': '海通证券' if direction == 'received' else '华夏资金交易员',
                'raw_text': text,
            }
            if reply:
                m['reply_to_message_id'] = reply
            out = rp.parse({'message': m, 'state': st, 'history': hist, 'options': {'session_id': sid, 'session_epoch': epoch}})
            st = out.state
            hist.append(m)
            per_msg.append((mid, list(out.mq_messages)))
        return per_msg, st, hist

    @staticmethod
    def _flat(per_msg):
        return [it for _, items in per_msg for it in items]

    # ---- 9 ----
    def test_09_ids_format_disjoint_across_sessions_epochs_and_deterministic(self) -> None:
        a, _, _ = self._run('华夏资金交易员-海通证券A')
        b, _, _ = self._run('华夏资金交易员-海通证券B')
        ids_a, ids_b = _biz_ids(self._flat(a)), _biz_ids(self._flat(b))
        self.assertTrue({i.split('-')[0] for i in ids_a} >= {'QT', 'INQ', 'DL', 'CM', 'CV'}, ids_a)
        for i in ids_a | ids_b:
            self.assertRegex(i, ID_RE)
        self.assertEqual(ids_a & ids_b, set(), 'same dialog in two sessions must not share business ids')
        a_reset, _, _ = self._run('华夏资金交易员-海通证券A', epoch='ep-after-reset')
        self.assertEqual(_biz_ids(self._flat(a_reset)) & ids_a, set(), 'reset_session (new epoch) must not reuse ids')
        a2, _, _ = self._run('华夏资金交易员-海通证券A')
        self.assertEqual(sorted(_biz_ids(self._flat(a2))), sorted(ids_a), 'replay must be deterministic')
        self.assertEqual([it['payload']['eventId'] for it in self._flat(a2)], [it['payload']['eventId'] for it in self._flat(a)])

    def test_09b_reply_to_yesterday_does_not_collide_with_today_ledger(self) -> None:
        sid = '华夏资金交易员-海通证券-跨日'
        day1 = [
            ('D1_QT', '2026-12-09T09:10:00+08:00', 'received', '出7D 1.58% 单笔5000万起 押利率债', None),
            ('D1_INQ', '2026-12-09T09:12:00+08:00', 'sent', '我方借7D', 'D1_QT'),
        ]
        p1, st1, h1 = self._run(sid, day1)
        day2_today = [
            ('D2_QT', '2026-12-10T09:10:00+08:00', 'received', '出14D 1.60% 单笔3000万起', None),
            ('D2_INQ', '2026-12-10T09:12:00+08:00', 'sent', '我方借14D', 'D2_QT'),
        ]
        p_today, _, _ = self._run(sid, day2_today)  # 今日新账本
        day2_ref = [('D2_REF', '2026-12-10T09:30:00+08:00', 'sent', '我方再借7D 3000万 1.57%', 'D1_QT')]
        p_ref, _, _ = self._run(sid, day2_ref, state=st1, history=h1)  # 引用昨日 -> 用昨日账本
        ids_today = _biz_ids(self._flat(p_today))
        ids_ref = _biz_ids(self._flat(p_ref))
        self.assertTrue(ids_today, 'today ledger produced no ids')
        self.assertEqual(ids_today & ids_ref, set(), (ids_today, ids_ref))
        self.assertEqual(ids_today & _biz_ids(self._flat(p1)), set())

    # ---- 10 ----
    def test_10_event_ids(self) -> None:
        from huaxia.repo_parser.mq_format import build_repo_raw_message_mq_item

        a, _, _ = self._run('华夏资金交易员-海通证券E')
        biz_ev = [it['payload']['eventId'] for it in self._flat(a)]
        for e in biz_ev:
            self.assertRegex(e, EVENT_ID_RE)
        self.assertEqual(len(biz_ev), len(set(biz_ev)))
        raw_ev = []
        for sid in ('10001:private:20001', '10001:private:20002'):
            ev = {'post_type': 'message', 'message_type': 'private', 'self_id': '10001', 'message_id': 'same-mid',
                  'message_seq': 3, 'time': 1796866200, 'user_id': sid.rsplit(':', 1)[1],
                  'message': [{'type': 'text', 'data': {'text': 'x'}}]}
            raw_ev.append(build_repo_raw_message_mq_item(ev, session_id=sid)['payload']['eventId'])
        for e in raw_ev:
            self.assertRegex(e, EVENT_ID_RE)
        self.assertNotEqual(raw_ev[0], raw_ev[1], 'same message_seq in two sessions must give different raw eventIds')
        raw_same_sess = [build_repo_raw_message_mq_item(
            {'post_type': 'message', 'message_type': 'private', 'self_id': 'x', 'message_id': mid, 'message_seq': i + 1,
             'time': 1796866200 + i, 'user_id': 'y', 'message': [{'type': 'text', 'data': {'text': mid}}]},
            session_id='华夏资金交易员-海通证券E')['payload']['eventId'] for i, (mid, *_r) in enumerate(M1_DIALOG)]
        self.assertEqual(set(raw_same_sess) & set(biz_ev), set())

    # ---- 11 ----
    def test_11_version_monotonic_and_key_order(self) -> None:
        a, _, _ = self._run('华夏资金交易员-海通证券V')
        flat = self._flat(a)
        by_topic: dict[str, list[dict]] = {}
        for it in flat:
            by_topic.setdefault(it['topic'], []).append(it['payload'])
        deal = by_topic.get('huaxia.repo.deal') or []
        self.assertEqual([(p['eventType'], p['data'].get('version')) for p in deal],
                         [('inquiry.created', 1), ('inquiry.updated', 2), ('deal.created', 3), ('deal.updated', 4), ('deal.cancelled', 5)])
        quote = by_topic.get('huaxia.repo.quote') or []
        self.assertEqual([(p['eventType'], p['data'].get('version')) for p in quote], [('quote.created', 1), ('quote.updated', 2)])
        cm = by_topic.get('huaxia.repo.collateral.match') or []
        cv = by_topic.get('huaxia.repo.collateral.verify') or []
        self.assertEqual([p['data'].get('version') for p in cm], [1])
        self.assertEqual([p['data'].get('version') for p in cv], [1])
        for p in deal:
            keys = list(p['data'].keys())
            exp_head = ['inquiryId', 'dealId', 'version', 'status'] if 'dealId' in p['data'] else ['inquiryId', 'version', 'status']
            self.assertEqual(keys[: len(exp_head)], exp_head, keys)
        for p in quote:
            self.assertEqual(list(p['data'].keys())[:3], ['quoteId', 'version', 'status'])
        for p in cm:
            self.assertEqual(list(p['data'].keys()), ['matchId', 'inquiryId', 'version', 'bonds'])
        for p in cv:
            self.assertEqual(list(p['data'].keys()), ['verifyId', 'matchId', 'inquiryId', 'version', 'bonds'])

    def test_11b_unchanged_content_not_sent_and_version_not_bumped(self) -> None:
        dialog = [
            ('Q1', '2026-12-10T09:10:00+08:00', 'received', '出7D 1.58% 单笔5000万起 押利率债', None),
            ('Q2', '2026-12-10T09:11:00+08:00', 'received', '出7D 1.56% 单笔5000万起 押利率债', None),
            ('Q3', '2026-12-10T09:12:00+08:00', 'received', '出7D 1.56% 单笔5000万起 押利率债', None),
            ('Q4', '2026-12-10T09:13:00+08:00', 'received', '出7D 1.55% 单笔5000万起 押利率债', None),
        ]
        per, _, _ = self._run('华夏资金交易员-海通证券Q', dialog)
        q = {mid: [it['payload'] for it in items if it['topic'] == 'huaxia.repo.quote'] for mid, items in per}
        self.assertEqual([p['data']['version'] for p in q['Q1']], [1])
        self.assertEqual([p['data']['version'] for p in q['Q2']], [2])
        self.assertEqual(q['Q3'], [], 'unchanged quote must not be re-sent')
        self.assertEqual([p['data']['version'] for p in q['Q4']], [3])
        self.assertEqual(len({p['data']['quoteId'] for v in q.values() for p in v}), 1)

    # ---- 12（非 IM 路径保持原值） ----
    def test_12a_non_im_path_message_ids_unchanged(self) -> None:
        a, _, _ = self._run('华夏资金交易员-海通证券N')
        for mid, items in a:
            for it in items:
                self.assertEqual(it['payload']['messageId'], mid)
        reply_map = {mid: reply for mid, _t, _d, _x, reply in M1_DIALOG}
        for mid, items in a:
            for it in items:
                self.assertEqual(it['payload']['replyToMessageId'], reply_map[mid] or '')


class _ImHubHarness:
    """离线 IM 路径：SessionEngineHub(db_store=None) + 录制 transport，hub.receive_im_event 当场处理。"""

    def __init__(self, tc: unittest.TestCase, env_extra: dict | None = None) -> None:
        from huaxia.msg_receiver_service import SessionEngineHub, ThreeRouteDownstreamPusher

        tmp = tempfile.TemporaryDirectory(prefix='hx-im-wire-', ignore_cleanup_errors=True)
        tc.addCleanup(tmp.cleanup)
        env = {'MSG_RECEIVER_MEDIA_DIR': str(Path(tmp.name) / 'media'), 'REPO_DEAL_CONDITION_RULE': 'oral_required',
               'IM_DEFAULT_DOMAIN': 'spot_bond', 'MSG_RECEIVER_PUBLIC_ONLY': '0', **(env_extra or {})}
        p = patch.dict(os.environ, env)
        p.start()
        tc.addCleanup(p.stop)
        for k in ('MQ_TOPIC_REPO', 'MQ_TOPIC_REPO_DEAL'):
            if k not in env and k in os.environ:
                os.environ.pop(k)
        self.transport = RecordingTransport()
        self.pub = MqQueuePublisher(transport=self.transport, retry_base_ms=100)
        self.hub = SessionEngineHub(engine_mode='dsl', max_workers=2, pusher=ThreeRouteDownstreamPusher(timeout=2),
                                    db_store=None, mq_publisher=self.pub, kafka_bootstrap_servers='')
        tc.addCleanup(self.hub.close)

    def send(self, self_id: str, peer: str, mid: str, seq: int, t: int, text: str, *, sent: bool, reply: tuple | None = None,
             domain: str | None = None, self_name: str = '华夏资金交易员', peer_name: str = '海通证券') -> dict:
        segs = []
        if reply:
            segs.append({'type': 'reply', 'data': {'id': reply[0], 'text': reply[1], 'time': reply[2], 'user_id': reply[3]}})
        segs.append({'type': 'text', 'data': {'text': text}})
        ev = {'post_type': 'message_sent' if sent else 'message', 'message_type': 'private', 'time': t, 'self_id': self_id,
              'message_id': mid, 'message_seq': seq, 'user_id': self_id if sent else peer, 'message': segs,
              'sender': {'user_id': self_id if sent else peer, 'nickname': self_name if sent else peer_name},
              'self_name': self_name, 'target_name': peer_name}
        if sent:
            ev['target_id'] = peer
        if domain:
            ev['domain'] = domain
        return self.hub.receive_im_event(ev)


class ImPathWireTests(unittest.TestCase):
    """验收点 12（IM 路径）、13（outbox 行 topic）与缺陷 6（sd-）。"""

    def _money_dialog(self, h: _ImHubHarness, self_id: str, peer: str) -> dict[str, tuple]:
        t0 = 1796866200
        sent_msgs: dict[str, tuple] = {}
        for seq, (mid, _t, direction, text, reply) in enumerate(M1_DIALOG, start=1):
            rm = f'im-{mid}'
            ts = t0 + seq * 60
            rp = None
            if reply:
                r = sent_msgs[f'im-{reply}']
                rp = (f'im-{reply}', r[0], r[1], r[2])
            ack = h.send(self_id, peer, rm, seq, ts, text, sent=(direction == 'sent'), reply=rp, domain='money_market')
            self.assertEqual(ack['status'], 'processed', ack)
            sent_msgs[rm] = (text, ts, self_id if direction == 'sent' else peer, reply)
        return sent_msgs

    def test_12b_im_path_message_ids_are_raw_and_joinable(self) -> None:
        h = _ImHubHarness(self)
        msgs = self._money_dialog(h, '10001', '20001')
        pls = h.transport.payloads()
        raw = [p for t, p in pls if t == 'huaxia.repo.message']
        biz = [(t, p) for t, p in pls if t.startswith('huaxia.repo.') and t != 'huaxia.repo.message']
        self.assertEqual(len(raw), len(M1_DIALOG))
        raw_ids = {p['data']['message_id'] for p in raw}
        self.assertEqual(raw_ids, set(msgs))
        self.assertTrue(biz)
        for t, p in biz:
            with self.subTest(topic=t, ev=p['eventType']):
                self.assertIn(p['messageId'], raw_ids, 'business messageId must equal collector message_id')
                exp_reply = f"im-{msgs[p['messageId']][3]}" if msgs[p['messageId']][3] else ''
                self.assertEqual(p['replyToMessageId'], exp_reply)
                self.assertNotIn(':', p['messageId'])
                for k in BIZ_ID_KEYS:
                    if p['data'].get(k):
                        self.assertRegex(p['data'][k], ID_RE)
                self.assertIsInstance(p['data'].get('version'), int)
        qt = next(p['data']['quoteId'] for t, p in biz if t == 'huaxia.repo.quote')
        inq0 = next(p for t, p in biz if p['eventType'] == 'inquiry.created')
        self.assertEqual(inq0['data']['sourceQuoteId'], qt)
        cm = next(p for t, p in biz if t == 'huaxia.repo.collateral.match')
        self.assertEqual(cm['data']['inquiryId'], inq0['data']['inquiryId'])
        cv = next(p for t, p in biz if t == 'huaxia.repo.collateral.verify')
        self.assertEqual(cv['data']['matchId'], cm['data']['matchId'])
        self.assertEqual([p['eventType'] for t, p in biz if t == 'huaxia.repo.deal'],
                         ['inquiry.created', 'inquiry.updated', 'deal.created', 'deal.updated', 'deal.cancelled'])

    def test_12c_two_im_sessions_disjoint_ids(self) -> None:
        h = _ImHubHarness(self)
        self._money_dialog(h, '10001', '20001')
        self._money_dialog(h, '10001', '20002')
        per_sess: dict[str, set] = {}
        for _t, p in h.transport.payloads():
            d = p.get('data') or {}
            for k in BIZ_ID_KEYS:
                if d.get(k):
                    per_sess.setdefault(p['sessionId'], set()).add(d[k])
        self.assertEqual(len(per_sess), 2)
        a, b = per_sess.values()
        self.assertEqual(a & b, set())
        ev = [p['eventId'] for _t, p in h.transport.payloads()]
        self.assertEqual(len(ev), len(set(ev)))

    def test_13b_parse_topic_env_routes_deal_to_default_topic(self) -> None:
        h = _ImHubHarness(self, {'MQ_TOPIC_REPO': 'huaxia.parse.repo'})
        self._money_dialog(h, '10001', '20003')
        topics = {t for t, _p in h.transport.payloads()}
        self.assertIn('huaxia.repo.deal', topics)
        self.assertFalse(any(t.startswith('huaxia.parse.') for t in topics), topics)
        self.assertTrue(any(m['topic'] == 'huaxia.repo.deal' for m in h.pub.list_messages(limit=500)))
        self.assertFalse(any(m['topic'].startswith('huaxia.parse.') and m.get('route') != 'staging' for m in h.pub.list_messages(limit=500)))

    def test_defect6_quebee_deal_ids_use_sd_prefix_deterministically(self) -> None:
        h = _ImHubHarness(self)
        t0 = 1796866200
        kw = {'domain': 'spot_bond', 'self_name': '华夏现券交易员', 'peer_name': '国利-张三'}
        h.send('30001', '40001', 'sp-01', 1, t0 + 10, '24国开10 ofr 2.01 2000', sent=True, **kw)
        h.send('30001', '40001', 'sp-02', 2, t0 + 20, 'done', sent=False, **kw)
        h.send('30001', '40001', 'sp-03', 3, t0 + 30, '量改为3000', sent=True, reply=('sp-02', 'done', t0 + 20, '40001'), **kw)
        deals = [p for t, p in h.transport.payloads() if t == 'quebee.deal_details']
        self.assertGreaterEqual(len(deals), 2, [t for t, _ in h.transport.payloads()])
        for p in deals:
            self.assertTrue(p['data']['secondaryTradeID'].startswith('sd-'), p['data']['secondaryTradeID'])
            self.assertEqual(p['data']['secondaryTradeID'], p['data']['execID'])
        self.assertEqual(len({p['data']['secondaryTradeID'] for p in deals}), 1, 'amend keeps the same sd- id')
        self.assertEqual([p['data']['size'] for p in deals], ['2000', '3000'])
        sess = h.hub._sessions.get(('spot_bond', '30001:private:40001'))
        internal = [d['deal_id'] for d in ((sess or {}).get('state') or {}).get('deals') or []]
        self.assertEqual(['sd-' + i[3:] for i in internal if i.startswith('bd-')], [deals[0]['data']['secondaryTradeID']])
        # Quebee msgID 口径不变（内部编号）
        self.assertTrue(all(p['msgID'].startswith('30001:private:40001:') for p in deals))


# ======================================================================================
# 缺陷 7：未实现方法 -> JSON 405 + X-Request-ID
# ======================================================================================


class MethodNotAllowedTests(unittest.TestCase):
    def setUp(self) -> None:
        from test_im_public_api import ImHarness

        env = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '1', 'IM_REORDER_WINDOW_MS': '0'})
        env.start()
        self.addCleanup(env.stop)
        self.h = ImHarness(self, api_token='k405')
        self.h.headers = {'Authorization': 'Bearer k405'}

    def test_defect7_put_patch_return_json_405_with_request_id(self) -> None:
        for method in ('PUT', 'PATCH'):
            with self.subTest(method=method):
                with self.assertLogs('huaxia.msg_receiver', level='DEBUG') as cm:
                    code, body, hdrs = self.h.call(method, '/v1/messages', b'{}', headers={'X-Request-ID': f'rid-{method}'},
                                                   content_type='application/json')
                self.assertEqual(code, 405)
                self.assertEqual(body, {'error': 'METHOD_NOT_ALLOWED', 'retryable': False, 'request_id': f'rid-{method}'})
                self.assertEqual(hdrs.get('x-request-id'), f'rid-{method}')
                self.assertTrue((hdrs.get('content-type') or '').startswith('application/json'))
                acc = [json.loads(l.split('[ACCESS] ', 1)[1]) for l in cm.output if '[ACCESS] ' in l]
                self.assertTrue(any(a['request_id'] == f'rid-{method}' and a['status'] == 405 for a in acc), acc)
        code, body, hdrs = self.h.call('PUT', '/v1/messages', b'{}', content_type='application/json')
        self.assertEqual(code, 405)
        self.assertRegex(hdrs.get('x-request-id') or '', r'^[0-9a-f]{32}$')
        self.assertEqual(body.get('request_id'), hdrs.get('x-request-id'))

    def test_defect7_head_has_request_id_and_no_body(self) -> None:
        import http.client

        host, port = self.h.server.server_address
        conn = http.client.HTTPConnection(host, port, timeout=10)
        conn.request('HEAD', '/v1/messages', headers={'X-Request-ID': 'rid-head'})
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 405)
        self.assertEqual(resp.getheader('X-Request-ID'), 'rid-head')
        # HEAD 响应不得带消息体：用原始 socket 检查服务端没有在头之后写出字节
        import socket

        s = socket.create_connection((host, port), timeout=5)
        s.sendall(b'HEAD /v1/messages HTTP/1.1\r\nHost: x\r\nX-Request-ID: rid-head2\r\nConnection: close\r\n\r\n')
        data = b''
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
        s.close()
        head, _, rest = data.partition(b'\r\n\r\n')
        self.assertIn(b'405', head.split(b'\r\n')[0])
        self.assertEqual(rest, b'', 'HEAD response must not carry a body (RFC 9110 §9.3.2)')

    def test_rfc9110_405_carries_allow_header(self) -> None:
        code, _body, hdrs = self.h.call('PUT', '/v1/messages', b'{}', content_type='application/json')
        self.assertEqual(code, 405)
        self.assertIn('allow', hdrs, 'RFC 9110 §15.5.6: a 405 response MUST include an Allow header')


# ======================================================================================
# live Kafka：断网 -> retry_pending -> 多实例并发补投 -> Kafka 上恰好一次，字节/时间戳不变
# ======================================================================================


def _live_kafka() -> str | None:
    bs = (os.environ.get('KAFKA_BOOTSTRAP_SERVERS') or '127.0.0.1:9092').strip()
    try:
        from huaxia.kafka_wire import PureKafkaProducer

        prod = PureKafkaProducer(bs, timeout_s=1.5)
        try:
            ok = bool(prod.probe().get('ok'))
        finally:
            prod.close()
    except Exception:  # noqa: BLE001
        ok = False
    if os.environ.get('HUAXIA_REQUIRE_LIVE_KAFKA') == '1':
        return bs if ok else 'REQUIRED_BUT_DOWN'
    return bs if ok else None


class LiveKafkaOutboxTests(unittest.TestCase):
    TOPIC = 'huaxia.e2e.outbox-regress'

    def test_live_recovery_exactly_once_bytes_and_timestamps(self) -> None:
        bs = _live_kafka()
        if bs is None:
            self.skipTest('live Kafka not reachable (set HUAXIA_REQUIRE_LIVE_KAFKA=1 to require)')
        self.assertNotEqual(bs, 'REQUIRED_BUT_DOWN', 'HUAXIA_REQUIRE_LIVE_KAFKA=1 but broker unreachable')
        from huaxia.kafka_wire import PureKafkaConsumer

        tag = 'lk' + uuid.uuid4().hex[:8]
        sid = f'regress-{tag}'
        tmp = tempfile.TemporaryDirectory(prefix='hx-live-outbox-', ignore_cleanup_errors=True)
        self.addCleanup(tmp.cleanup)
        db = Path(tmp.name) / 'o.sqlite3'
        st0 = UnifiedRelationalStore.from_sqlite(db)
        self.addCleanup(st0.close)
        n = 15
        items = [make_item(tag, i, topic=self.TOPIC, session=sid, send_ms=1_796_000_000_000 + i * 1000) for i in range(n)]
        down = MqQueuePublisher(db_store=st0, kafka_bootstrap_servers='127.0.0.1:1', retry_base_ms=100, claim_lease_ms=60_000)
        recs = enqueue(down, items, sid)
        down.close()
        self.assertEqual({r['status'] for r in recs}, {'retry_pending'})
        time.sleep(0.3)
        pubs = []
        for _ in range(3):
            s = UnifiedRelationalStore.from_sqlite(db)
            self.addCleanup(s.close)
            p = MqQueuePublisher(db_store=s, kafka_bootstrap_servers=bs, retry_base_ms=100, claim_lease_ms=60_000)
            self.addCleanup(p.close)
            pubs.append(p)
        concurrent_drain(pubs, threads_per_pub=2, until=lambda: all(r['status'] == 'published' for r in rows_like(st0, f'mq-{tag}-')), timeout_s=90)
        cons = PureKafkaConsumer(bs, [self.TOPIC], auto_offset_reset='earliest', client_id=f'hx-regress-{tag}')
        self.addCleanup(cons.close)
        got: list = []
        deadline = time.time() + 30
        while time.time() < deadline:
            for r in cons.poll(max_wait_ms=300):
                if r.headers.get('session_id') == sid:
                    got.append(r)
            if len(got) >= n:
                time.sleep(1.0)
                got.extend(r for r in cons.poll(max_wait_ms=300) if r.headers.get('session_id') == sid)
                break
        cnt = Counter(r.headers.get('mq_message_id') for r in got)
        self.assertEqual(set(cnt), {it['mq_message_id'] for it in items})
        self.assertEqual({k: v for k, v in cnt.items() if v != 1}, {})
        by_id = {it['mq_message_id']: it for it in items}
        rows = {r['mq_message_id']: r for r in rows_like(st0, f'mq-{tag}-')}
        for r in got:
            it = by_id[r.headers['mq_message_id']]
            self.assertEqual(r.value_bytes, it['payload_json'].encode('utf-8'))
            self.assertEqual(hashlib.sha256(r.value_bytes).hexdigest(), it['payload_sha256'])
            self.assertEqual(int(r.timestamp_ms), it['send_time_ms'])
            row = rows[r.headers['mq_message_id']]
            self.assertEqual((row['status'], int(row['kafka_offset']), int(row['kafka_partition'])), ('published', r.offset, r.partition))


if __name__ == '__main__':
    unittest.main()
