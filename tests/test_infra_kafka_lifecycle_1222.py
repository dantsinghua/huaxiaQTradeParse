"""仅在内存中注入 Kafka 帧和应答故障，验证队列的持久化与恢复。"""
import hashlib
import struct

import pytest

from huaxia import kafka_wire, mq_publisher, persistence
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.persistence import UnifiedRelationalStore


class BrokerSocket:
    def __init__(self, reply):
        self.writes = []
        self.reply = reply
        self.buffer = b''

    def sendall(self, frame):
        self.writes.append(frame)
        if self.reply == 'timeout':
            return
        body = b'' if self.reply == 'empty' else (
            struct.pack('>ih', 1, 5) + b'topic'
            + struct.pack('>iihq', 1, 0, 7 if self.reply == 'broker-timeout' else 0, 15)
        )
        self.buffer = struct.pack('>i', 4 + len(body)) + frame[8:12] + body

    def recv(self, size):
        if self.reply == 'timeout':
            raise TimeoutError()
        chunk, self.buffer = self.buffer[:size], self.buffer[size:]
        return chunk

    def close(self):
        pass


@pytest.fixture
def store():
    db = UnifiedRelationalStore.from_sqlite()
    try:
        yield db
    finally:
        db.close()


def enqueue(queue):
    item = {
        'topic': 'topic', 'mq_message_id': 'mid-99', 'route': 'repo_raw_message', 'message_id': '99',
        'payload_json': '{}', 'payload_sha256': hashlib.sha256(b'{}').hexdigest(), 'send_time_ms': 123456,
    }
    return queue.enqueue_prebuilt_messages(domain='money_market', session_id='conv', session_epoch='',
                                           turn_no=1, mq_messages=[item])[0]


def producer_for(monkeypatch, sock):
    producer = kafka_wire.PureKafkaProducer('memory:9092', protocol_compat='0.9')
    producer._conn._plan = kafka_wire.select_conservative_api_plan({}, compat_mode='0.9')
    monkeypatch.setattr(producer, '_routes_for_topic', lambda topic: {0: ('memory', 9092)})
    monkeypatch.setattr(producer._conn, '_ensure_sock_unlocked', lambda: sock)
    return producer


@pytest.mark.parametrize('reply', ['timeout', 'empty', 'broker-timeout'])
@pytest.mark.parametrize('persist', [False, True])
def test_unconfirmed_produce_never_sends_twice_even_after_queue_reload(monkeypatch, store, reply, persist):
    socket = BrokerSocket(reply)
    producer = producer_for(monkeypatch, socket)
    queue = MqQueuePublisher(db_store=store if persist else None, kafka_producer=producer)
    first = enqueue(queue)
    assert len(socket.writes) == 1
    if persist:
        queue = MqQueuePublisher(db_store=store, kafka_producer=producer)
    monkeypatch.setattr(mq_publisher, '_epoch_ms_now', lambda: 2000000000000)
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: 2000000000000)
    socket.reply = 'ok'
    drained = queue.drain()
    repeated = enqueue(queue)
    manual = queue.retry_by_id('mid-99')
    assert len(socket.writes) == 1
    assert drained['drained'] == 0
    for view in (first, repeated, manual):
        assert view['status'] == 'outcome_unknown'
        assert view['attempts'] == 1 and not view['next_retry_at_ms']
        assert not view['published_at'] and view['kafka_offset'] is None


def test_prewrite_failure_remains_recoverable(monkeypatch, store):
    socket = BrokerSocket('ok')
    producer = producer_for(monkeypatch, socket)
    queue = MqQueuePublisher(db_store=store, kafka_producer=producer)
    with monkeypatch.context() as patch:
        def unavailable(topic):
            raise ConnectionRefusedError()
        patch.setattr(producer, '_routes_for_topic', unavailable)
        assert enqueue(queue)['status'] == 'retry_pending'
    assert socket.writes == []
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: 2000000000000)
    assert queue.drain()['drained'] == 1
    record = store.get_mq_outbox_record('mid-99')
    assert (record['status'], record['kafka_offset'], len(socket.writes)) == ('published', 15, 1)


def test_bare_produce_timeout_is_not_evidence_of_a_prewrite_failure(monkeypatch, store):
    socket = BrokerSocket('ok')
    producer = producer_for(monkeypatch, socket)
    queue = MqQueuePublisher(db_store=store, kafka_producer=producer)

    def interrupted(*args):
        raise TimeoutError()

    with monkeypatch.context() as patch:
        patch.setattr(producer._conn, 'rpc', interrupted)
        assert enqueue(queue)['status'] == 'outcome_unknown'
    monkeypatch.setattr(persistence, 'epoch_ms_now', lambda: 2000000000000)
    assert queue.drain()['drained'] == 0
    assert socket.writes == []
