"""纯标准库 RFC 6455 WebSocket 服务端/客户端及 Kafka MQ 实时按 `sendTime` 保序消费推送中心。

核心职责：
1. 实现零外部依赖的 RFC 6455 WebSocket 握手、分帧编解码（支持 <126 / 16-bit / 64-bit 全尺寸 JSON 报文与 Ping/Pong 保活）；
2. 当配置 `KAFKA_BOOTSTRAP_SERVERS` 时，后台消费线程通过 `PureKafkaConsumer` 直接从真实 Kafka Broker 订阅四路 Topic
   （`quebee.inquiry` / `quebee.quote_new` / `quebee.deal_details` / `huaxia.repo.parse`），校验 `payload_sha256` 零篡改后，
   **严格按照消息真实发送时间 `sendTime` 升序**排序并实时推送给所有前端 WebSocket 订阅页面；
3. 未配置外部 Kafka 时自动衔接本地 `MqQueuePublisher` Outbox 事件流，保持完全一致的 `sendTime` 保序 WebSocket 契约；
4. 内置 `SimpleWebSocketClient` 供 BFF 网关透传（`msg_tester_web.py` `/api/mq/ws` -> `msg_receiver` `/v1/mq/ws`）与自动化集成测试直接连调。
"""
from __future__ import annotations

import base64
import bisect
import hashlib
import json
import logging
import os
import queue
import socket
import ssl
import struct
import threading
import time
import urllib.parse
import weakref
from typing import Any

from huaxia.kafka_wire import KafkaFetchedRecord, PureKafkaConsumer

_WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'


def compute_ws_accept(sec_ws_key: str) -> str:
    digest = hashlib.sha1((sec_ws_key.strip() + _WS_GUID).encode('ascii')).digest()
    return base64.b64encode(digest).decode('ascii')


def ws_encode_frame(payload: bytes, *, opcode: int = 0x1, mask_key: bytes | None = None) -> bytes:
    """编码 RFC 6455 WebSocket 帧（服务端发送 mask_key=None，客户端发送传 4 字节 mask_key）。"""
    fin_op = 0x80 | (opcode & 0x0F)
    mask_bit = 0x80 if mask_key else 0x00
    n = len(payload)
    hdr = bytearray([fin_op])
    if n < 126:
        hdr.append(mask_bit | n)
    elif n <= 65535:
        hdr.append(mask_bit | 126)
        hdr.extend(struct.pack('>H', n))
    else:
        hdr.append(mask_bit | 127)
        hdr.extend(struct.pack('>Q', n))
    if mask_key:
        hdr.extend(mask_key)
        masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
        return bytes(hdr) + masked
    return bytes(hdr) + payload


def ws_encode_text(text: str, *, mask_key: bytes | None = None) -> bytes:
    return ws_encode_frame(text.encode('utf-8'), opcode=0x1, mask_key=mask_key)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError('WS_EOF')
        buf.extend(chunk)
    return bytes(buf)


# 服务端/转发端按连接持久化半帧缓冲：读帧中途 TimeoutError 时已收字节保留到下次调用，避免帧错位。
_FRAME_BUFFERS: 'weakref.WeakKeyDictionary[Any, bytearray]' = weakref.WeakKeyDictionary()
_FRAME_BUFFERS_LOCK = threading.Lock()


def _frame_buffer_for(sock: Any) -> bytearray | None:
    try:
        with _FRAME_BUFFERS_LOCK:
            buf = _FRAME_BUFFERS.get(sock)
            if buf is None:
                buf = bytearray()
                _FRAME_BUFFERS[sock] = buf
            return buf
    except TypeError:
        return None


def _fill_buffer(sock: Any, buf: bytearray, n: int, *, persistent: bool) -> None:
    while len(buf) < n:
        want = n - len(buf)
        chunk = sock.recv(min(65536, max(4096, want)) if persistent else want)
        if not chunk:
            raise ConnectionError('WS_EOF')
        buf.extend(chunk)


def ws_read_frame(
    sock: socket.socket,
    *,
    max_bytes: int = 16 * 1024 * 1024,
    buffer: bytearray | None = None,
) -> tuple[int, bytes]:
    """从 socket 读取单个完整 WebSocket 帧，返回 `(opcode, unmasked_payload)`。

    `buffer` 为同一连接复用的接收缓冲；未传时按 socket 对象自动绑定一份。帧未收齐就超时时抛出
    TimeoutError，但已收字节留在缓冲里，下次调用从同一帧继续拼接，不会错位。
    """
    persistent = True
    buf = buffer if buffer is not None else _frame_buffer_for(sock)
    if buf is None:
        # 无法绑定弱引用的对象只按需精确读取，不多收后续字节。
        buf, persistent = bytearray(), False
    _fill_buffer(sock, buf, 2, persistent=persistent)
    b0, b1 = buf[0], buf[1]
    opcode = b0 & 0x0F
    is_masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    pos = 2
    if length == 126:
        _fill_buffer(sock, buf, pos + 2, persistent=persistent)
        (length,) = struct.unpack('>H', bytes(buf[pos:pos + 2]))
        pos += 2
    elif length == 127:
        _fill_buffer(sock, buf, pos + 8, persistent=persistent)
        (length,) = struct.unpack('>Q', bytes(buf[pos:pos + 8]))
        pos += 8
    if length > max_bytes:
        raise ValueError(f'WS_FRAME_TOO_LARGE:{length}')
    mask_len = 4 if is_masked else 0
    total = pos + mask_len + length
    _fill_buffer(sock, buf, total, persistent=persistent)
    mask_key = bytes(buf[pos:pos + mask_len])
    data = bytes(buf[pos + mask_len:total]) if length > 0 else b''
    del buf[:total]
    if is_masked and data:
        data = bytes(b ^ mask_key[i & 3] for i, b in enumerate(data))
    return opcode, data


class _WsClientSubscriber:
    def __init__(self, *, domain_filter: str = '', session_filter: str = '', topic_filter: str = '') -> None:
        self._filters: tuple[str, str, str] = (domain_filter, session_filter, topic_filter)
        self.out_queue: queue.Queue[dict[str, Any] | None] = queue.Queue(maxsize=1024)
        self.closed = False

    @property
    def domain_filter(self) -> str:
        return self._filters[0]

    @domain_filter.setter
    def domain_filter(self, value: str) -> None:
        _, s, t = self._filters
        self._filters = (value, s, t)

    @property
    def session_filter(self) -> str:
        return self._filters[1]

    @session_filter.setter
    def session_filter(self, value: str) -> None:
        d, _, t = self._filters
        self._filters = (d, value, t)

    @property
    def topic_filter(self) -> str:
        return self._filters[2]

    @topic_filter.setter
    def topic_filter(self, value: str) -> None:
        d, s, _ = self._filters
        self._filters = (d, s, value)

    def set_filters(self, domain_filter: str, session_filter: str, topic_filter: str) -> tuple[str, str, str]:
        """以不可变三元组原子替换过滤条件，避免并发广播读到撕裂状态。"""
        triple = (domain_filter, session_filter, topic_filter)
        self._filters = triple
        return triple

    def matches(self, ev: dict[str, Any]) -> bool:
        domain_f, session_f, topic_f = self._filters
        if domain_f and ev.get('domain') != domain_f:
            return False
        if session_f and ev.get('session_id') != session_f:
            return False
        if topic_f and ev.get('topic') != topic_f:
            return False
        return True

    def push(self, msg: dict[str, Any]) -> None:
        if self.closed:
            return
        try:
            self.out_queue.put_nowait(msg)
        except queue.Full:
            try:
                self.out_queue.get_nowait()
                self.out_queue.put_nowait(msg)
            except (queue.Empty, queue.Full):
                pass


def _extract_event_send_time_ms(payload: dict[str, Any], fallback_ms: int = 0) -> int:
    st = payload.get('sendTime')
    if isinstance(st, (int, float)) and not isinstance(st, bool) and st > 0:
        return int(st)
    if isinstance(st, str) and st.strip():
        s = st.strip()
        if s.isdigit():
            return int(s)
        try:
            from datetime import datetime
            return int(datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp() * 1000)
        except ValueError:
            pass
    data = payload.get('data')
    if isinstance(data, dict):
        fq = data.get('fqUpdateTime')
        if isinstance(fq, (int, float)) and not isinstance(fq, bool) and fq > 0:
            return int(fq)
    return int(fallback_ms or int(time.time() * 1000))


def _infer_route_from_topic(topic: str, payload: dict[str, Any]) -> tuple[str, str]:
    ev = str(payload.get('eventType') or '')
    if topic.startswith('huaxia.repo.collateral.match') or ev.startswith('collateral.match.'):
        return 'money_market', 'repo_collateral_match'
    if topic.startswith('huaxia.repo.collateral.verify') or ev.startswith('collateral.verify.'):
        return 'money_market', 'repo_collateral_verify'
    if topic.startswith('huaxia.repo.quote') or (ev.startswith('quote.') and 'sessionId' in payload):
        return 'money_market', 'repo_quote'
    if topic.startswith('huaxia.repo.message') or ev == 'message.created':
        return 'money_market', 'repo_raw_message'
    if topic.startswith('huaxia.repo.deal') or ev.startswith(('inquiry.', 'deal.')):
        data = payload.get('data') if isinstance(payload.get('data'), dict) else {}
        return 'money_market', ('repo_deal' if data.get('dealId') else 'repo_inquiry')
    if topic.startswith('huaxia.repo') or ev == 'repo_parse_result' or payload.get('domain') == 'money_market':
        return 'money_market', 'repo_result'
    if topic == 'quebee.inquiry' or ('data' in payload and 'eventType' not in payload):
        return 'spot_bond', 'inquiry'
    if topic == 'quebee.quote_new' or ev.startswith('quote_'):
        return 'spot_bond', 'batch_quote'
    if topic == 'quebee.deal_details' or ev == 'deal_details':
        return 'spot_bond', 'deal'
    return str(payload.get('domain') or 'spot_bond'), 'unknown'


def _resolve_repo_deal_topic() -> str:
    # 与 mq_format.get_configured_repo_topics / mq_publisher.stats_snapshot 共用同一解析（排除 huaxia.parse.* 暂存名）
    from huaxia.mq_publisher import resolve_repo_deal_topic

    return resolve_repo_deal_topic()


def _snapshot_limit(value) -> int:
    try:
        return max(1, min(int(value), 1000))
    except (ValueError, TypeError, OverflowError):
        return 300


class MqWebSocketStreamHub:
    """Kafka -> WebSocket 实时消费广播中心（严格按 `sendTime` 升序维护历史快照与增量推送）。"""

    def __init__(
        self,
        *,
        kafka_bootstrap_servers: str | None = None,
        topics: list[str] | None = None,
        auto_start_consumer: bool = True,
        max_history: int = 1500,
        reorder_grace_ms: int = 60,
        logger: logging.Logger | None = None,
    ) -> None:
        self.kafka_bootstrap_servers = (kafka_bootstrap_servers or '').strip()
        self.topics = list(dict.fromkeys(
            topics
            or [
                os.environ.get('MQ_TOPIC_BOND_INQUIRY', 'quebee.inquiry'),
                os.environ.get('MQ_TOPIC_BOND_QUOTE', 'quebee.quote_new'),
                os.environ.get('MQ_TOPIC_BOND_DEAL', 'quebee.deal_details'),
                _resolve_repo_deal_topic(),
                os.environ.get('MQ_TOPIC_REPO_QUOTE', 'huaxia.repo.quote'),
                os.environ.get('MQ_TOPIC_REPO_COLLATERAL_MATCH', 'huaxia.repo.collateral.match'),
                os.environ.get('MQ_TOPIC_REPO_COLLATERAL_VERIFY', 'huaxia.repo.collateral.verify'),
                os.environ.get('MQ_TOPIC_REPO_MESSAGE', 'huaxia.repo.message'),
            ]
        ))
        self.max_history = max(128, int(max_history))
        self.reorder_grace_ms = max(0, int(reorder_grace_ms))
        self.logger = logger or logging.getLogger('huaxia.mq_ws_hub')

        self._lock = threading.Lock()
        self._seq = 0
        # 严格按 (sendTime, seq) 升序维护的有序列表
        self._ordered_keys: list[tuple[int, int]] = []
        self._ordered_events: list[dict[str, Any]] = []
        self._seen_ids: set[str] = set()
        self._subscribers: set[_WsClientSubscriber] = set()

        self._stop_evt = threading.Event()
        self._consumer_thread: threading.Thread | None = None
        self._consumer_connected = False
        self._consumer_last_error: str | None = None
        self._consumed_from_kafka_count = 0

        if self.kafka_bootstrap_servers and auto_start_consumer:
            self.start_kafka_consumer()

    def start_kafka_consumer(self) -> None:
        if not self.kafka_bootstrap_servers:
            return
        if self._consumer_thread is not None and self._consumer_thread.is_alive():
            return
        self._stop_evt.clear()
        t = threading.Thread(target=self._kafka_consume_loop, name='huaxia-kafka-ws-consumer', daemon=True)
        self._consumer_thread = t
        t.start()

    def stop(self) -> None:
        self._stop_evt.set()
        with self._lock:
            subs = list(self._subscribers)
            self._subscribers.clear()
        for sub in subs:
            sub.closed = True
            try:
                sub.out_queue.put_nowait(None)
            except queue.Full:
                pass
        if self._consumer_thread is not None and self._consumer_thread.is_alive():
            self._consumer_thread.join(timeout=2.0)

    def status_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                'source': 'kafka' if self.kafka_bootstrap_servers else 'local_outbox',
                'kafka_bootstrap_servers': self.kafka_bootstrap_servers,
                'kafka_consumer_connected': self._consumer_connected,
                'kafka_consumer_last_error': self._consumer_last_error,
                'consumed_from_kafka_count': self._consumed_from_kafka_count,
                'buffered_events': len(self._ordered_events),
                'active_ws_clients': len(self._subscribers),
                'topics': list(self.topics),
                'ordered_by': 'sendTime_asc',
            }

    def _kafka_consume_loop(self) -> None:
        consumer: PureKafkaConsumer | None = None
        while not self._stop_evt.is_set():
            try:
                if consumer is None:
                    consumer = PureKafkaConsumer(
                        self.kafka_bootstrap_servers,
                        self.topics,
                        auto_offset_reset='earliest',
                        client_id='huaxia-ws-consumer',
                    )
                records = consumer.poll(max_wait_ms=180)
                with self._lock:
                    self._consumer_connected = True
                    self._consumer_last_error = None
                if records:
                    # 若同一微批后还有紧邻乱序到达的消息，短暂聚合窗口按 sendTime 升序整批提交
                    if self.reorder_grace_ms > 0:
                        time.sleep(self.reorder_grace_ms / 1000.0)
                        more = consumer.poll(max_wait_ms=30)
                        if more:
                            records.extend(more)
                    self._ingest_kafka_batch(records)
            except Exception as exc:  # noqa: BLE001
                with self._lock:
                    self._consumer_connected = False
                    self._consumer_last_error = f'{type(exc).__name__}:{exc}'[:200]
                if consumer is not None:
                    consumer.close()
                    consumer = None
                self._stop_evt.wait(0.5)
        if consumer is not None:
            consumer.close()

    def _ingest_kafka_batch(self, records: list[KafkaFetchedRecord]) -> None:
        batch_events: list[dict[str, Any]] = []
        for rec in records:
            raw_json = rec.value_bytes.decode('utf-8', errors='replace')
            actual_sha = hashlib.sha256(rec.value_bytes).hexdigest()
            expected_sha = rec.headers.get('payload_sha256') or ''
            if expected_sha and expected_sha != actual_sha:
                self.logger.error('[KAFKA-WS] payload SHA-256 mismatch on %s[%d]@%d', rec.topic, rec.partition, rec.offset)
                continue
            try:
                payload = json.loads(raw_json)
            except Exception:  # noqa: BLE001
                continue
            if not isinstance(payload, dict):
                continue

            domain_hdr = rec.headers.get('domain') or ''
            route_hdr = rec.headers.get('route') or ''
            inf_dom, inf_route = _infer_route_from_topic(rec.topic, payload)
            domain = domain_hdr or inf_dom
            route = route_hdr or inf_route
            session_id = rec.headers.get('session_id') or ''
            if not session_id and '::' in rec.key:
                session_id = rec.key.split('::', 1)[1]
            if not session_id:
                session_id = str(payload.get('sessionId') or payload.get('sessionID') or '')
            mq_id = rec.headers.get('mq_message_id') or str(payload.get('eventId') or '') or f'kafka-{rec.topic}-{rec.partition}-{rec.offset}'
            send_time_ms = _extract_event_send_time_ms(payload, fallback_ms=rec.timestamp_ms)
            ext_msg_id = str(payload.get('messageId') or payload.get('msgID') or '')
            ext_sub_id = str(payload.get('eventId') or payload.get('msgId') or ext_msg_id)

            batch_events.append({
                'mq_message_id': mq_id,
                'source': 'kafka',
                'topic': rec.topic,
                'route': route,
                'domain': domain,
                'session_id': session_id,
                'partition': rec.partition,
                'offset': rec.offset,
                'sendTime': send_time_ms,
                'sendTimeRaw': payload.get('sendTime'),
                'eventType': str(payload.get('eventType') or ''),
                'replyToMessageId': str(payload.get('replyToMessageId') or ''),
                'message_id': ext_msg_id,
                'sub_msg_id': ext_sub_id,
                'payload_sha256': actual_sha,
                'payload_json': raw_json,
                'payload': payload,
            })

        # 严格按照消息发送时间 sendTime 升序排列后再推向所有前端订阅端！
        batch_events.sort(key=lambda e: (int(e['sendTime']), int(e.get('offset') or 0), str(e['sub_msg_id'])))
        for ev in batch_events:
            self._commit_and_broadcast_event(ev, from_kafka=True)

    def ingest_local_record(self, rec: dict[str, Any]) -> None:
        """未启用外部 Kafka Broker（或双路备份去重）时，把零篡改 Outbox 记录按 `sendTime` 升序推入 WebSocket 流。"""
        if rec.get('route') == 'staging':
            return
        if self.kafka_bootstrap_servers and rec.get('status') == 'published':
            # 已真实写入 Kafka 的记录由 PureKafkaConsumer 从 Kafka Topic 消费回推，确保 100% 走真实 Kafka 消费链路
            return
        raw_json = str(rec['payload_json'])
        payload = json.loads(raw_json)
        send_time_ms = int(rec.get('send_time_ms') or _extract_event_send_time_ms(payload))
        ev = {
            'mq_message_id': str(rec['mq_message_id']),
            'source': 'local_outbox',
            'topic': str(rec['topic']),
            'route': str(rec.get('route') or _infer_route_from_topic(str(rec['topic']), payload)[1]),
            'domain': str(rec['domain']),
            'session_id': str(rec['session_id']),
            'partition': rec.get('kafka_partition', 0),
            'offset': rec.get('kafka_offset', int(rec.get('turn_no') or 0)),
            'sendTime': send_time_ms,
            'sendTimeRaw': payload.get('sendTime'),
            'eventType': str(payload.get('eventType') or ''),
            'replyToMessageId': str(payload.get('replyToMessageId') or ''),
            'message_id': str(rec.get('message_id') or payload.get('messageId') or payload.get('msgID') or ''),
            'sub_msg_id': str(payload.get('eventId') or payload.get('msgId') or payload.get('messageId') or payload.get('msgID') or ''),
            'payload_sha256': str(rec['payload_sha256']),
            'payload_json': raw_json,
            'payload': payload,
        }
        self._commit_and_broadcast_event(ev, from_kafka=False)

    def _commit_and_broadcast_event(self, ev: dict[str, Any], *, from_kafka: bool) -> None:
        with self._lock:
            mq_id = str(ev['mq_message_id'])
            if mq_id in self._seen_ids:
                return
            self._seen_ids.add(mq_id)
            self._seq += 1
            seq = self._seq
            if from_kafka:
                self._consumed_from_kafka_count += 1
            ev_with_seq = {**ev, 'seq': seq}
            key = (int(ev['sendTime']), seq)
            idx = bisect.bisect_right(self._ordered_keys, key)
            self._ordered_keys.insert(idx, key)
            self._ordered_events.insert(idx, ev_with_seq)
            while len(self._ordered_events) > self.max_history:
                removed = self._ordered_events.pop(0)
                self._ordered_keys.pop(0)
                self._seen_ids.discard(str(removed.get('mq_message_id') or ''))
            subs = [s for s in self._subscribers if not s.closed and s.matches(ev_with_seq)]

        ws_msg = {'type': 'mq_event', 'ordered_by': 'sendTime_asc', 'event': ev_with_seq}
        for sub in subs:
            try:
                sub.push(ws_msg)
            except Exception:  # noqa: BLE001 - 单订阅者异常不得中断其余订阅者广播
                self.logger.warning('[KAFKA-WS] failed to push event to subscriber', exc_info=True)

    def snapshot_events(
        self,
        *,
        domain: str = '',
        session_id: str = '',
        topic: str = '',
        limit: int = 300,
    ) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._ordered_events)
        if domain:
            items = [x for x in items if x.get('domain') == domain]
        if session_id:
            items = [x for x in items if x.get('session_id') == session_id]
        if topic:
            items = [x for x in items if x.get('topic') == topic]
        # 已按 (sendTime, seq) 严格升序排列，截取最近 limit 条仍保持 sendTime 升序
        lim = _snapshot_limit(limit)
        return items[-lim:]

    def serve_http_upgrade(self, handler: Any, query_params: dict[str, list[str]] | None = None) -> None:
        """在标准库 `BaseHTTPRequestHandler.do_GET` 内完成 RFC 6455 升级并持续推送实时按 `sendTime` 排序的 MQ 消息。"""
        qs = query_params or {}
        sec_key = handler.headers.get('Sec-WebSocket-Key')
        upgrade_hdr = (handler.headers.get('Upgrade') or '').lower()
        if not sec_key or 'websocket' not in upgrade_hdr:
            raw = b'{"error":"WEBSOCKET_UPGRADE_REQUIRED"}'
            handler.send_response(426, 'Upgrade Required')
            handler.send_header('Content-Type', 'application/json')
            handler.send_header('Content-Length', str(len(raw)))
            handler.end_headers()
            handler.wfile.write(raw)
            return

        domain_f = ((qs.get('domain') or [''])[0]).strip()
        session_f = ((qs.get('session_id') or [''])[0]).strip()
        topic_f = ((qs.get('topic') or [''])[0]).strip()
        limit_f = _snapshot_limit((qs.get('limit') or ['300'])[0])

        accept_val = compute_ws_accept(sec_key)
        sock: socket.socket = handler.connection
        resp_lines = (
            'HTTP/1.1 101 Switching Protocols\r\n'
            'Upgrade: websocket\r\n'
            'Connection: Upgrade\r\n'
            f'Sec-WebSocket-Accept: {accept_val}\r\n'
            '\r\n'
        )
        sock.sendall(resp_lines.encode('ascii'))
        handler.close_connection = True

        sub = _WsClientSubscriber(domain_filter=domain_f, session_filter=session_f, topic_filter=topic_f)
        with self._lock:
            self._subscribers.add(sub)
            init_events = [x for x in self._ordered_events if sub.matches(x)][-limit_f:]
            status_info = {
                'source': 'kafka' if self.kafka_bootstrap_servers else 'local_outbox',
                'kafka_bootstrap_servers': self.kafka_bootstrap_servers,
                'kafka_consumer_connected': self._consumer_connected,
                'topics': list(self.topics),
            }

        write_lock = threading.Lock()

        def _safe_send(frame: bytes) -> bool:
            try:
                with write_lock:
                    sock.sendall(frame)
                return True
            except OSError:
                return False

        # 首帧发送严格按 sendTime 升序排列的历史快照
        init_msg = json.dumps(
            {
                'type': 'mq_snapshot',
                'ordered_by': 'sendTime_asc',
                **status_info,
                'events': init_events,
            },
            ensure_ascii=False,
        )
        if not _safe_send(ws_encode_text(init_msg)):
            with self._lock:
                self._subscribers.discard(sub)
            return

        reader_done = threading.Event()

        def _reader_worker() -> None:
            frame_buf = bytearray()
            try:
                sock.settimeout(60.0)
                while not reader_done.is_set() and not self._stop_evt.is_set():
                    try:
                        opcode, data = ws_read_frame(sock, buffer=frame_buf)
                    except TimeoutError:
                        if not _safe_send(ws_encode_frame(b'hb', opcode=0x9)):
                            break
                        continue
                    if opcode == 0x8:  # Close
                        _safe_send(ws_encode_frame(b'', opcode=0x8))
                        break
                    if opcode == 0x9:  # Ping -> Pong
                        _safe_send(ws_encode_frame(data[:125], opcode=0xA))
                        continue
                    if opcode == 0x1 and data:  # Client text command (e.g. subscribe filter update / replay)
                        try:
                            cmd = json.loads(data.decode('utf-8'))
                        except Exception:  # noqa: BLE001
                            continue
                        if isinstance(cmd, dict):
                            act = cmd.get('action')
                            if act == 'subscribe':
                                new_dom, new_sid, new_top = sub.set_filters(
                                    str(cmd.get('domain') or '').strip(),
                                    str(cmd.get('session_id') or '').strip(),
                                    str(cmd.get('topic') or '').strip(),
                                )
                                snap = self.snapshot_events(
                                    domain=new_dom,
                                    session_id=new_sid,
                                    topic=new_top,
                                    limit=cmd.get('limit', 300),
                                )
                                sub.push({
                                    'type': 'mq_snapshot',
                                    'ordered_by': 'sendTime_asc',
                                    **self.status_snapshot(),
                                    'events': snap,
                                })
                            elif act == 'ping':
                                sub.push({'type': 'pong', 'ts': int(time.time() * 1000)})
            except (OSError, ConnectionError, ValueError):
                pass
            finally:
                reader_done.set()
                sub.closed = True
                try:
                    sub.out_queue.put_nowait(None)
                except queue.Full:
                    pass

        rt = threading.Thread(target=_reader_worker, daemon=True)
        rt.start()
        try:
            while not reader_done.is_set() and not self._stop_evt.is_set():
                try:
                    out_obj = sub.out_queue.get(timeout=0.5)
                except queue.Empty:
                    continue
                if out_obj is None:
                    break
                if not _safe_send(ws_encode_text(json.dumps(out_obj, ensure_ascii=False))):
                    break
        finally:
            reader_done.set()
            sub.closed = True
            with self._lock:
                self._subscribers.discard(sub)


class SimpleWebSocketClient:
    """纯标准库 RFC 6455 WebSocket 客户端（用于 `msg_tester_web` 代理转发及集成自动化验收测试）。

    线程约定：允许一个线程 `recv_json` 的同时由另一个线程 `send_json` / `close`。
    所有写操作（含收包时自动回 Pong）经 `_send_lock` 串行；`wss://` 下 OpenSSL 连接不允许并发读写，
    因此读也复用同一把锁（每次 recv 调用持锁，最长持有一个读超时周期）。`close()` 幂等。
    """

    _CLOSE_LOCK_WAIT_S = 2.0
    _closed = False

    def __init__(self, ws_url: str, *, headers: dict[str, str] | None = None, timeout_s: float = 10.0) -> None:
        parsed = urllib.parse.urlsplit(ws_url)
        host = parsed.hostname or '127.0.0.1'
        port = parsed.port or (443 if parsed.scheme == 'wss' else 80)
        path_q = (parsed.path or '/') + (f'?{parsed.query}' if parsed.query else '')

        self._closed = False
        self._state_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._tls = parsed.scheme == 'wss'
        self._recv_lock = self._send_lock if self._tls else threading.Lock()
        self._max_frame_bytes = 16 * 1024 * 1024
        self._leftover = bytearray()

        raw_sock = socket.create_connection((host, port), timeout=timeout_s)
        self._sock = raw_sock
        try:
            raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self._tls:
                ca_file = (os.environ.get('HTTP_CA_FILE') or '').strip() or None
                ctx = ssl.create_default_context(cafile=ca_file)
                self._sock = ctx.wrap_socket(raw_sock, server_hostname=host)
            self._handshake(host, port, path_q, headers)
        except BaseException:
            self._closed = True
            for s in {id(self._sock): self._sock, id(raw_sock): raw_sock}.values():
                try:
                    s.close()
                except OSError:
                    pass
            raise

    def _handshake(self, host: str, port: int, path_q: str, headers: dict[str, str] | None) -> None:
        raw_key = base64.b64encode(os.urandom(16)).decode('ascii')
        expected_accept = compute_ws_accept(raw_key)
        req_lines = [
            f'GET {path_q} HTTP/1.1',
            f'Host: {host}:{port}',
            'Upgrade: websocket',
            'Connection: Upgrade',
            f'Sec-WebSocket-Key: {raw_key}',
            'Sec-WebSocket-Version: 13',
        ]
        for hk, hv in (headers or {}).items():
            req_lines.append(f'{hk}: {hv}')
        req_lines.append('\r\n')
        self._sock.sendall('\r\n'.join(req_lines).encode('utf-8'))

        resp_buf = bytearray()
        while b'\r\n\r\n' not in resp_buf:
            chunk = self._sock.recv(4096)
            if not chunk:
                raise ConnectionError('WS_HANDSHAKE_EOF')
            resp_buf.extend(chunk)
            if len(resp_buf) > 65536:
                raise ValueError('WS_HANDSHAKE_TOO_LARGE')

        head_bytes, leftover = bytes(resp_buf).split(b'\r\n\r\n', 1)
        head_str = head_bytes.decode('latin-1')
        if not head_str.startswith('HTTP/1.1 101'):
            raise ConnectionError(f'WS_HANDSHAKE_REJECTED:{head_str.splitlines()[0] if head_str else ""}')
        if expected_accept not in head_str:
            raise ConnectionError('WS_ACCEPT_MISMATCH')
        self._leftover = bytearray(leftover)

    @property
    def closed(self) -> bool:
        return self._closed

    def _send_frame(self, frame: bytes) -> None:
        with self._send_lock:
            if self._closed:
                raise ConnectionError('WS_CLIENT_CLOSED')
            self._sock.sendall(frame)

    def _ensure_buffered(self, n: int) -> None:
        while len(self._leftover) < n:
            with self._recv_lock:
                if self._closed:
                    raise ConnectionError('WS_CLIENT_CLOSED')
                chunk = self._sock.recv(min(65536, max(4096, n - len(self._leftover))))
            if not chunk:
                raise ConnectionError('WS_CLIENT_EOF')
            self._leftover.extend(chunk)

    def recv_json(self, *, timeout_s: float = 10.0) -> dict[str, Any]:
        if self._closed:
            raise ConnectionError('WS_CLIENT_CLOSED')
        self._sock.settimeout(timeout_s)
        max_bytes = getattr(self, '_max_frame_bytes', 16 * 1024 * 1024)
        while True:
            # 先把完整帧头与负载累积到 self._leftover 再消费，避免 TimeoutError 截断半帧导致后续帧错位
            self._ensure_buffered(2)
            b0, b1 = self._leftover[0], self._leftover[1]
            opcode = b0 & 0x0F
            is_masked = bool(b1 & 0x80)
            length = b1 & 0x7F
            pos = 2
            if length == 126:
                self._ensure_buffered(pos + 2)
                (length,) = struct.unpack('>H', bytes(self._leftover[pos:pos + 2]))
                pos += 2
            elif length == 127:
                self._ensure_buffered(pos + 8)
                (length,) = struct.unpack('>Q', bytes(self._leftover[pos:pos + 8]))
                pos += 8
            if length > max_bytes:
                raise ValueError('WS_FRAME_TOO_LARGE')
            mask_len = 4 if is_masked else 0
            total_len = pos + mask_len + length
            self._ensure_buffered(total_len)
            mask_key = bytes(self._leftover[pos:pos + mask_len]) if is_masked else b''
            data = bytes(self._leftover[pos + mask_len:total_len]) if length > 0 else b''
            del self._leftover[:total_len]
            if is_masked and data:
                data = bytes(b ^ mask_key[i & 3] for i, b in enumerate(data))
            if opcode == 0x9:  # Ping -> send masked Pong（与 send_json 共用写锁）
                self._send_frame(ws_encode_frame(data[:125], opcode=0xA, mask_key=os.urandom(4)))
                continue
            if opcode == 0x8:
                raise ConnectionError('WS_CLOSED_BY_SERVER')
            if opcode == 0x1:
                return json.loads(data.decode('utf-8'))

    def send_json(self, obj: dict[str, Any]) -> None:
        raw = json.dumps(obj, ensure_ascii=False)
        self._send_frame(ws_encode_text(raw, mask_key=os.urandom(4)))

    def close(self) -> None:
        with self._state_lock:
            if self._closed:
                return
            self._closed = True
        # 读线程可能正持锁阻塞在一个读超时周期内；等不到锁时跳过 Close 帧，直接关闭底层连接。
        got = self._send_lock.acquire(timeout=self._CLOSE_LOCK_WAIT_S)
        try:
            if got:
                try:
                    self._sock.sendall(ws_encode_frame(b'', opcode=0x8, mask_key=os.urandom(4)))
                except OSError:
                    pass
            try:
                self._sock.close()
            except OSError:
                pass
        finally:
            if got:
                self._send_lock.release()
