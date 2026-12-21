"""补投隔离与 Kafka 多节点路由。只使用合成消息、临时数据库和进程内协议应答。"""
import hashlib
import json
import sqlite3
import struct
import time
from types import MethodType

import pytest

from huaxia import kafka_wire as wire
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.persistence import UnifiedRelationalStore


def _row(mid, seq=1, raw='{"sample":1}'):
    return {
        'mq_message_id': mid, 'topic': 'synthetic', 'route': 'quote',
        'domain': 'spot_bond', 'session_id': 'synthetic-session',
        'message_id': mid, 'parser_service': 'bond_parser', 'partition_key': mid,
        'send_time_ms': seq, 'payload_json': raw,
        'payload_sha256': hashlib.sha256(raw.encode()).hexdigest(),
        'status': 'staged', 'attempts': 0,
    }


def test_sqlite_drain_isolates_corrupt_rows_before_transport_and_ws(tmp_path):
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'drain.sqlite')
    sent, pushed = [], []

    class Hub:
        def ingest_local_record(self, rec):
            pushed.append(rec['mq_message_id'])
            json.loads(rec['payload_json'])

    pub = MqQueuePublisher(
        db_store=store, ws_hub=Hub(),
        transport=lambda topic, key, raw: sent.append((key, raw)) or True,
    )
    bad = [
        {**_row('hash'), 'payload_sha256': 'a' * 64},
        _row('broken', raw='{"sample":'),
        _row('non-object', raw='[]'),
        {**_row('forbidden'), 'domain': 'money_market', 'topic': 'quebee.inquiry'},
        {**_row('topic'), 'topic': ''},
        _row('empty', raw=''),
        _row('hash-missing'),
        _row('attempts'),
    ]
    try:
        for row in [*bad, _row('good', 2), {**_row('audit'), 'route': 'staging'}]:
            store.save_mq_outbox_record(row)
        with store._driver.transaction(write=True) as cur:
            cur.execute("UPDATE hx_mq_outbox SET payload_sha256='' WHERE mq_message_id='hash-missing'")
            cur.execute("UPDATE hx_mq_outbox SET attempts='invalid' WHERE mq_message_id='attempts'")
            cur.execute('SELECT mq_message_id, payload_json, payload_sha256 FROM hx_mq_outbox')
            originals = {r['mq_message_id']: (r['payload_json'], r['payload_sha256']) for r in cur.fetchall()}
        result = pub.drain()
        assert result['drained'] == len(bad) + 1
        assert sent == [('good', b'{"sample":1}')]
        assert pushed == ['good']
        with store._driver.transaction(write=False) as cur:
            cur.execute('SELECT * FROM hx_mq_outbox')
            persisted = {r['mq_message_id']: r for r in cur.fetchall()}
        assert persisted['good']['status'] == 'published'
        assert persisted['audit']['status'] == 'staged'
        for row in bad:
            mid = row['mq_message_id']
            saved = persisted[mid]
            assert saved['status'] == 'dead_letter'
            assert saved['last_error'] and saved['claim_token'] is None
            assert saved['lease_until_ms'] == saved['next_retry_at_ms'] == 0
            assert (saved['payload_json'], saved['payload_sha256']) == originals[mid]
        assert pub.drain()['drained'] == 0
        assert pub.retry_by_id('hash-missing')['status'] == 'dead_letter'
        assert len(sent) == 1
    finally:
        pub.close()
        store.close()


@pytest.mark.parametrize('field', ['payload_json', 'payload_sha256', 'topic', 'domain',
                                  'partition_key', 'session_id', 'parser_service'])
def test_memory_drain_skips_only_bad_row(field):
    sent = []
    pub = MqQueuePublisher(transport=lambda topic, key, raw: sent.append(key) or True)
    bad = _row('bad')
    del bad[field]
    # 模拟内存中一条已损坏的历史记录，绕过新消息的入队前校验。
    with pub._lock:
        for row in (bad, _row('good', 2)):
            pub._by_id[row['mq_message_id']] = row
            pub._recent.appendleft(row)
    assert pub.drain()['drained'] == 2
    assert pub._by_id['bad']['status'] == 'dead_letter'
    assert pub._by_id['bad']['claim_token'] is None
    assert sent == ['good']
    assert pub.drain()['drained'] == 0


def test_drain_keeps_retry_backoff_and_surfaces_database_errors(tmp_path, monkeypatch):
    store = UnifiedRelationalStore.from_sqlite(tmp_path / 'retries.sqlite')

    def unavailable(*args):
        raise TimeoutError()

    pub = MqQueuePublisher(db_store=store, transport=unavailable, retry_base_ms=60_000)
    try:
        store.save_mq_outbox_record(_row('temporarily-unavailable'))
        before = time.time_ns() // 1_000_000
        assert pub.drain()['drained'] == 1
        retry = store.get_mq_outbox_record('temporarily-unavailable')
        assert retry['status'] == 'retry_pending' and retry['attempts'] == 1
        assert retry['next_retry_at_ms'] >= before + 60_000
        assert pub.drain()['drained'] == 0

        def db_error(*args, **kwargs):
            raise sqlite3.OperationalError('temporary')

        store.save_mq_outbox_record(_row('damaged', raw='{'))
        monkeypatch.setattr(store, 'finish_mq_outbox_delivery', db_error)
        with pytest.raises(sqlite3.OperationalError):
            pub.drain()
        assert store.get_mq_outbox_record('damaged')['status'] == 'sending'
    finally:
        pub.close()
        store.close()


def _metadata(version, leaders, *, partition_error=0):
    buf = bytearray(struct.pack('>i', 0) if version == 4 else b'')
    buf.extend(struct.pack('>i', 2))
    for node in (1, 2):
        buf.extend(struct.pack('>i', node) + wire._pack_kstr(f'node{node}') + struct.pack('>i', 9000 + node))
        if version == 4:
            buf.extend(wire._pack_kstr(None))
    if version == 4:
        buf.extend(wire._pack_kstr('synthetic') + struct.pack('>i', 1))
    buf.extend(struct.pack('>ih', 1, 0) + wire._pack_kstr('synthetic'))
    if version == 4:
        buf.extend(b'\x00')
    buf.extend(struct.pack('>i', len(leaders)))
    for part, leader in enumerate(leaders):
        buf.extend(struct.pack('>hiiiiii', partition_error if leader > 0 else 5, part, leader, 1, 1, 1, 1))
    return bytes(buf)


def _produce_ack(partition, error=0):
    return (struct.pack('>i', 1) + wire._pack_kstr('synthetic')
            + struct.pack('>iihqqi', 1, partition, error, 41, -1, 0))


def _stub_connections(monkeypatch, client, rpc):
    # 同一进程可能有真实 Kafka 客户端在后台刷新元数据，模拟协议只挂在本次客户端。
    ranges = {3: (0, 4), 0: (0, 3), 1: (0, 4), 2: (0, 2)}
    connect = client._connection

    def connection(address):
        conn = connect(address)
        monkeypatch.setattr(conn, 'fetch_api_versions', lambda: (0, ranges))
        monkeypatch.setattr(conn, 'rpc', MethodType(rpc, conn))
        return conn

    monkeypatch.setattr(client, '_connection', connection)
    connection(client._seeds[0])


@pytest.mark.parametrize('mode,version', [('auto', 0), ('modern', 4)])
def test_producer_routes_and_refreshes_same_partition(monkeypatch, mode, version):
    metadata, produces = [], []
    key = next(str(i) for i in range(100) if wire.crc32c(str(i).encode()) % 2 == 1)

    def rpc(conn, api, ver, body):
        if api == 3:
            assert ver == version
            metadata.append(conn.host)
            return _metadata(ver, [1, 2] if len(metadata) == 1 else [-1, 1])
        assert api == 0
        topic, pos = wire._unpack_kstr(body, 12)
        assert topic == 'synthetic'
        part = struct.unpack_from('>i', body, pos + 4)[0]
        produces.append((conn.host, conn.port, part))
        return _produce_ack(part, 6 if len(produces) == 1 else 0)

    producer = wire.PureKafkaProducer('node1:9001', protocol_compat=mode)
    _stub_connections(monkeypatch, producer, rpc)
    try:
        result = producer.send_immutable('synthetic', key, b'{}', send_time_ms=1000)
        assert result['partition'] == 1 and result['offset'] == 41
        assert produces == [('node2', 9002, 1), ('node1', 9001, 1)]
        assert len(metadata) == 2
    finally:
        producer.close()


def test_producer_can_switch_bootstrap_and_unavailable_partition_is_not_remapped(monkeypatch):
    events = []

    def rpc(conn, api, ver, body):
        events.append((conn.host, api))
        if conn.host == 'offline':
            raise ConnectionRefusedError()
        if api == 3:
            return _metadata(ver, [-1, 2] if events.count(('node2', 3)) == 1 else [1, 2])
        assert api == 0
        return _produce_ack(0)

    producer = wire.PureKafkaProducer('offline:9000,node2:9002')
    _stub_connections(monkeypatch, producer, rpc)
    try:
        producer.send_immutable('synthetic', '', b'{}', send_time_ms=1000)
        assert events[-1] == ('node1', 0)
        assert events.count(('node2', 3)) == 2
    finally:
        producer.close()


def _fetch_response(entries):
    reply = bytearray(struct.pack('>ii', 0, 1) + wire._pack_kstr('synthetic') + struct.pack('>i', len(entries)))
    for part, error, offset in entries:
        batch = b''
        if not error:
            raw = wire.build_record_batch_v2(
                key_bytes=None, value_bytes=b'{}', timestamp_ms=2000 - part, headers=None,
            )
            batch = struct.pack('>q', offset) + raw[8:]
        reply.extend(struct.pack('>ihqqi', part, error, 51, 51, -1) + wire._pack_kbytes(batch))
    return bytes(reply)


@pytest.mark.parametrize('failed_api', [1, 2])
def test_consumer_groups_leaders_and_retries_without_losing_offsets(monkeypatch, failed_api):
    leaders = [1, 2]
    fetches, queries = [], []

    def rpc(conn, api, ver, body):
        if api == 3:
            return _metadata(ver, leaders)
        if api == 2:
            _, pos = wire._unpack_kstr(body, 8)
            part = struct.unpack_from('>i', body, pos + 4)[0]
            queries.append((conn.host, part))
            error = 6 if failed_api == 2 and part == 1 and leaders[1] == 2 else 0
            if error:
                leaders[1] = 1
            return (struct.pack('>i', 1) + wire._pack_kstr('synthetic')
                    + struct.pack('>iihqq', 1, part, error, -1, -1 if error else 50))
        assert api == 1 and ver == 4
        _, pos = wire._unpack_kstr(body, 21)
        count = struct.unpack_from('>i', body, pos)[0]
        replies = []
        for i in range(count):
            part, offset = struct.unpack_from('>iq', body, pos + 4 + 16 * i)
            fetches.append((conn.host, part, offset))
            error = 6 if failed_api == 1 and part == 1 and leaders[1] == 2 else 0
            if error:
                leaders[1] = 1
            replies.append((part, error, offset))
        return _fetch_response(replies)

    consumer = wire.PureKafkaConsumer('node1:9001', ['synthetic'], auto_offset_reset='latest')
    _stub_connections(monkeypatch, consumer, rpc)
    try:
        records = consumer.poll(max_wait_ms=0)
        assert [(r.partition, r.offset) for r in records] == [(1, 50), (0, 50)]
        assert ('node2', 1) in queries
        assert ('node1', 1, 50) in fetches
        if failed_api == 1:
            assert ('node2', 1, 50) in fetches
        assert consumer._offsets == {('synthetic', 0): 51, ('synthetic', 1): 51}
        assert [(r.partition, r.offset) for r in consumer.poll(max_wait_ms=0)] == [(1, 51), (0, 51)]
    finally:
        consumer.close()


def test_claim_error_does_not_retry_without_lease():
    calls = []

    class Store:
        def claim_due_mq_outbox_records(self, **options):
            calls.append(options)
            raise TypeError('database conversion failed')

    pub = MqQueuePublisher(db_store=Store(), transport=lambda *_: True)
    with pytest.raises(TypeError):
        pub.drain()
    assert calls == [{'limit': 100, 'lease_ms': pub.claim_lease_ms}]


def test_unexpected_delivery_failure_is_not_marked_as_invalid_data(monkeypatch):
    pub = MqQueuePublisher(transport=lambda *_: True)
    pub._remember_enqueued(_row('synthetic'))

    def programming_error(**kwargs):
        raise KeyError('unrelated internal state')

    monkeypatch.setattr(pub, '_deliver_raw_bytes', programming_error)
    with pytest.raises(KeyError):
        pub.drain()
    assert pub._by_id['synthetic']['status'] == 'sending'


def test_consumer_failed_fetch_does_not_commit_other_leaders(monkeypatch):
    outage = [True]

    def rpc(conn, api, ver, body):
        if api == 3:
            return _metadata(ver, [1, 2])
        assert api == 1
        if outage[0] and conn.host == 'node2':
            raise ConnectionRefusedError()
        return _fetch_response([(0 if conn.host == 'node1' else 1, 0, 7)])

    consumer = wire.PureKafkaConsumer('node1:9001', ['synthetic'])
    _stub_connections(monkeypatch, consumer, rpc)
    consumer._offsets = {('synthetic', 0): 7, ('synthetic', 1): 7}
    try:
        with pytest.raises(ConnectionRefusedError):
            consumer.poll(max_wait_ms=0)
        assert consumer._offsets == {('synthetic', 0): 7, ('synthetic', 1): 7}
        outage[0] = False
        assert [(r.partition, r.offset) for r in consumer.poll(max_wait_ms=0)] == [(1, 7), (0, 7)]
    finally:
        consumer.close()


def test_producer_invalidates_cache_without_repeating_ambiguous_timeout(monkeypatch):
    calls = []

    def rpc(conn, api, ver, body):
        calls.append((conn.host, api))
        if api == 3:
            return _metadata(ver, [2])
        raise TimeoutError()

    producer = wire.PureKafkaProducer('node1:9001')
    _stub_connections(monkeypatch, producer, rpc)
    try:
        with pytest.raises(TimeoutError):
            producer.send_immutable('synthetic', '', b'{}', send_time_ms=1)
        assert calls == [('node1', 3), ('node2', 0)]
        assert not producer._topic_routes
    finally:
        producer.close()


def test_metadata_v0_allows_offline_follower_only_with_known_leader(monkeypatch):
    # Kafka 3.8.1 三副本停一台时 v0 返回 REPLICA_NOT_AVAILABLE，仍有可服务的 leader。
    conn = wire._KafkaTcpConn('node1', 9001)
    monkeypatch.setattr(conn, 'rpc', lambda *_: _metadata(0, [2, 3, -1], partition_error=9))
    _, routes = wire._request_topic_metadata(conn, ['synthetic'], meta_version=0)
    assert routes == {'synthetic': {0: ('node2', 9002), 1: None, 2: None}}
