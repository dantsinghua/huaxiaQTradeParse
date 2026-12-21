"""已发出写请求但没有明确回执时，只由 Outbox 逐次退避。"""
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from huaxia.kafka_wire import KafkaWireError, PureKafkaProducer, _KafkaTcpConn


@pytest.mark.parametrize('fault', ['eof', 'reset', 'timeout', 'partial'])
def test_unknown_ack_is_not_written_twice(monkeypatch, fault):
    sock = Mock()
    if fault == 'partial':
        sock.sendall.side_effect = BrokenPipeError()
    elif fault == 'eof':
        sock.recv.return_value = b''
    else:
        sock.recv.side_effect = TimeoutError() if fault == 'timeout' else ConnectionResetError()
    conn = _KafkaTcpConn('unused', 1)
    producer = PureKafkaProducer('unused:1')
    monkeypatch.setattr(conn, '_ensure_sock_unlocked', lambda: sock)
    monkeypatch.setattr(conn, 'get_plan', lambda: SimpleNamespace(produce_version=0))
    monkeypatch.setattr(producer, '_connection', lambda *_: conn)
    monkeypatch.setattr(producer, '_routes_for_topic', lambda *_: {0: ('unused', 1)})
    with pytest.raises((KafkaWireError, OSError)):
        producer.send_immutable('test.topic', 'single', b'{}', send_time_ms=1)
    assert sock.sendall.call_count == 1
