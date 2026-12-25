"""纯标准库 Apache Kafka 全版本兼容二进制 Wire Protocol 客户端（覆盖银行存量旧版 Kafka 0.9/0.10/0.11/1.x/2.x 至新版 3.x/4.x）。

核心兼容与零篡改设计：
1. 零第三方依赖（仅用 `socket` / `struct` / `threading` / `zlib` / `json`），100% 兼容离线内网打包 `python -I -S -B` 闭包校验；
2. 保守优先的 Broker API 版本自适应协商（`ApiVersions` API Key 18 v0 + 断连回退 + `KAFKA_PROTOCOL_COMPAT` 显式兼容档位）：
   - 支持银行低版本 Kafka（0.9 / 0.10.x / CDH / HDP 存量集群）与高版本 Kafka（0.11 ~ 3.8+ / 4.0 KRaft）：
     * `Metadata` (Key 3)：默认优先使用全版本通用的保守 `v0`（0.8 ~ 3.8 全兼容，自动触发建 Topic），当高版本 `min_version > 0` 时自动升档至 `v4`；
     * `Produce` (Key 0)：自适应支持 `v0` (MessageSet magic=0, IEEE CRC-32)、`v2` (MessageSet magic=1 带毫秒 `sendTime`, IEEE CRC-32，适配 Kafka 0.10.x)
       及 `v3` (RecordBatch magic=2 带毫秒 `sendTime` + Headers, Castagnoli CRC-32C，适配 Kafka 0.11 ~ 4.x)；
       若存量集群升级中配置了旧日志格式（返回 `error_code=35/43 UNSUPPORTED_FOR_MESSAGE_FORMAT`），自动无缝降级至 `Produce v2 (magic=1)` 重发；
     * `ListOffsets` (Key 2)：优先使用保守通用的 `v1`（0.10.1 ~ 3.8+），0.8/0.9/0.10.0 自动回退 `v0`，4.0+ 自动升档 `v2`；
     * `Fetch` (Key 1) 与全格式解码器 `decode_record_batches`：自适应 `v0` / `v2` / `v4`，单一解码器同时透明解析 `magic=0`、`magic=1`、`magic=2` 三代消息格式；
3. `raw_payload_bytes` 原样写入与原样读出，全链路零字节篡改；所有消息时间戳严格使用真实发送时间 `sendTime`（毫秒），消费端严格按 `sendTime` 升序输出。
"""
from __future__ import annotations

import dataclasses
import json
import os
import socket
import struct
import threading
import time
from typing import Any, Callable, TypeVar
import zlib


# Castagnoli CRC-32C (polynomial 0x1EDC6F41, reflected 0x82F63B78) lookup table for Kafka RecordBatch v2 (magic=2)
def _build_crc32c_table() -> tuple[int, ...]:
    tbl: list[int] = []
    poly = 0x82F63B78
    for i in range(256):
        crc = i
        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ poly
            else:
                crc >>= 1
        tbl.append(crc & 0xFFFFFFFF)
    return tuple(tbl)


_CRC32C_TABLE = _build_crc32c_table()


def crc32c(data: bytes | memoryview) -> int:
    crc = 0xFFFFFFFF
    tbl = _CRC32C_TABLE
    for b in data:
        crc = tbl[(crc ^ b) & 0xFF] ^ (crc >> 8)
    return (crc ^ 0xFFFFFFFF) & 0xFFFFFFFF


def crc32_ieee(data: bytes | memoryview) -> int:
    """Kafka legacy MessageSet (magic=0 / magic=1) 标准 IEEE CRC-32。"""
    return zlib.crc32(data) & 0xFFFFFFFF


def _encode_uvarint(value: int) -> bytes:
    out = bytearray()
    v = value
    while v >= 0x80:
        out.append((v & 0x7F) | 0x80)
        v >>= 7
    out.append(v & 0x7F)
    return bytes(out)


def _encode_varint(value: int) -> bytes:
    zz = (value << 1) ^ (value >> 63)
    return _encode_uvarint(zz & 0xFFFFFFFFFFFFFFFF)


def _decode_uvarint(buf: bytes | memoryview, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    n = len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
        if shift > 70:
            raise ValueError('KAFKA_VARINT_OVERFLOW')
    raise ValueError('KAFKA_VARINT_TRUNCATED')


def _decode_varint(buf: bytes | memoryview, pos: int) -> tuple[int, int]:
    zz, pos = _decode_uvarint(buf, pos)
    val = (zz >> 1) ^ -(zz & 1)
    return val, pos


def _pack_kstr(s: str | None) -> bytes:
    if s is None:
        return struct.pack('>h', -1)
    raw = s.encode('utf-8')
    return struct.pack('>h', len(raw)) + raw


def _pack_kbytes(b: bytes | None) -> bytes:
    if b is None:
        return struct.pack('>i', -1)
    return struct.pack('>i', len(b)) + b


def _unpack_kstr(buf: bytes, pos: int) -> tuple[str | None, int]:
    (ln,) = struct.unpack_from('>h', buf, pos)
    pos += 2
    if ln < 0:
        return None, pos
    s = buf[pos : pos + ln].decode('utf-8', errors='replace')
    return s, pos + ln


def _unpack_kbytes(buf: bytes, pos: int) -> tuple[bytes | None, int]:
    (ln,) = struct.unpack_from('>i', buf, pos)
    pos += 4
    if ln < 0:
        return None, pos
    return buf[pos : pos + ln], pos + ln


def _extract_payload_send_time_ms(raw_bytes: bytes) -> int:
    """当超旧版 Kafka (magic=0, 0.8/0.9) 无外层 Record 时间戳时，只读解析 JSON 内置 `sendTime`（支持毫秒整数与 ISO-8601 字符串）以确保消费端严格按发送时间排序。"""
    try:
        doc = json.loads(raw_bytes.decode('utf-8'))
        if isinstance(doc, dict):
            st = doc.get('sendTime')
            if isinstance(st, (int, float)) and not isinstance(st, bool) and st > 0:
                return int(st)
            if isinstance(st, str) and st.strip():
                from datetime import datetime
                dt = datetime.fromisoformat(st.strip().replace('Z', '+00:00'))
                return int(dt.timestamp() * 1000)
            data = doc.get('data')
            if isinstance(data, dict):
                fq = data.get('fqUpdateTime')
                if isinstance(fq, (int, float)) and not isinstance(fq, bool) and fq > 0:
                    return int(fq)
    except Exception:  # noqa: BLE001
        pass
    return 0


def build_legacy_message_set(
    *,
    key_bytes: bytes | None,
    value_bytes: bytes,
    timestamp_ms: int,
    magic: int = 1,
) -> bytes:
    """构造兼容旧版 Kafka 0.8/0.9 (`magic=0`) 与 Kafka 0.10.x (`magic=1`，内置毫秒 `sendTime`) 的单条 MessageSet，value_bytes 零篡改。"""
    if magic not in (0, 1):
        raise ValueError(f'INVALID_LEGACY_MAGIC:{magic}')
    if magic == 1:
        # magic=1 (int8), attributes=0 (int8, CreateTime & no compression), timestamp (int64)
        prefix = struct.pack('>bbq', 1, 0, int(timestamp_ms))
    else:
        # magic=0 (int8), attributes=0 (int8)
        prefix = struct.pack('>bb', 0, 0)
    after_crc = prefix + _pack_kbytes(key_bytes) + _pack_kbytes(value_bytes)
    crc_val = crc32_ieee(after_crc)
    msg_bytes = struct.pack('>I', crc_val) + after_crc
    # offset(int64=0) + message_size(int32) + message_bytes
    return struct.pack('>qi', 0, len(msg_bytes)) + msg_bytes


def build_record_batch_v2(
    *,
    key_bytes: bytes | None,
    value_bytes: bytes,
    timestamp_ms: int,
    headers: list[tuple[str, bytes]] | None = None,
) -> bytes:
    """构造单条消息的 Kafka RecordBatch (magic=2, Kafka 0.11+)，value_bytes 原样写入绝不篡改。"""
    hdrs = headers or []
    rec_body = bytearray()
    rec_body.append(0)  # record attributes = 0
    rec_body.extend(_encode_varint(0))  # timestampDelta = 0
    rec_body.extend(_encode_varint(0))  # offsetDelta = 0
    if key_bytes is None:
        rec_body.extend(_encode_varint(-1))
    else:
        rec_body.extend(_encode_varint(len(key_bytes)))
        rec_body.extend(key_bytes)
    rec_body.extend(_encode_varint(len(value_bytes)))
    rec_body.extend(value_bytes)
    rec_body.extend(_encode_varint(len(hdrs)))
    for hk, hv in hdrs:
        hk_b = hk.encode('utf-8')
        rec_body.extend(_encode_varint(len(hk_b)))
        rec_body.extend(hk_b)
        if hv is None:
            rec_body.extend(_encode_varint(-1))
        else:
            rec_body.extend(_encode_varint(len(hv)))
            rec_body.extend(hv)

    record_bytes = _encode_varint(len(rec_body)) + bytes(rec_body)

    ts = int(timestamp_ms)
    after_crc = struct.pack(
        '>hiqqqhii',
        0,   # attributes (no compression, CreateTime)
        0,   # lastOffsetDelta
        ts,  # baseTimestamp = sendTime
        ts,  # maxTimestamp = sendTime
        -1,  # producerId
        -1,  # producerEpoch
        -1,  # baseSequence
        1,   # recordsCount
    ) + record_bytes

    crc_val = crc32c(after_crc)
    after_len = struct.pack('>ibI', 0, 2, crc_val) + after_crc
    return struct.pack('>qi', 0, len(after_len)) + after_len


@dataclasses.dataclass
class KafkaFetchedRecord:
    topic: str
    partition: int
    offset: int
    timestamp_ms: int
    key: str
    value_bytes: bytes
    headers: dict[str, str]


def decode_record_batches(topic: str, partition: int, raw: bytes) -> list[KafkaFetchedRecord]:
    """全版本兼容解码器：同时支持旧版 MessageSet (`magic=0` / `magic=1`) 与新版 RecordBatch (`magic=2`)。
    在 Kafka 二进制规范中，`magic` 字节恒位于每段起始偏移 +16 字节（`offset(8) + size(4) + crc/leaderEpoch(4)`）。
    """
    out: list[KafkaFetchedRecord] = []
    pos = 0
    total = len(raw)
    while pos + 12 <= total:
        base_offset, batch_len = struct.unpack_from('>qi', raw, pos)
        if batch_len <= 0 or pos + 12 + batch_len > total:
            # Fetch max_bytes 截断的尾部半包按 Kafka 协议规范安全忽略，下次轮询从最新 offset 拉取完整包
            break
        batch_start = pos + 12
        batch_end = batch_start + batch_len
        if batch_len < 6:
            break
        magic = raw[batch_start + 4]

        if magic in (0, 1):
            min_hdr = 14 if magic == 1 else 6
            if batch_len < min_hdr:
                break
            attrs = raw[batch_start + 5]
            compression = attrs & 0x07
            if compression != 0:
                pos = batch_end
                continue
            if magic == 1:
                (ts_ms,) = struct.unpack_from('>q', raw, batch_start + 6)
                cpos = batch_start + 14
            else:
                ts_ms = 0
                cpos = batch_start + 6
            if cpos + 4 > batch_end:
                break
            k_bytes, cpos = _unpack_kbytes(raw, cpos)
            if cpos + 4 > batch_end:
                break
            v_bytes, cpos = _unpack_kbytes(raw, cpos)
            val_b = v_bytes if v_bytes is not None else b''
            eff_ts = ts_ms if ts_ms > 0 else _extract_payload_send_time_ms(val_b)
            out.append(
                KafkaFetchedRecord(
                    topic=topic,
                    partition=partition,
                    offset=base_offset,
                    timestamp_ms=eff_ts,
                    key=k_bytes.decode('utf-8', errors='replace') if k_bytes else '',
                    value_bytes=val_b,
                    headers={},
                )
            )
        elif magic == 2:
            if batch_len < 49:
                break
            (
                _leader_epoch,
                _magic,
                _crc,
                attrs,
                _last_delta,
                base_ts,
                _max_ts,
                _prod_id,
                _prod_epoch,
                _base_seq,
                rec_count,
            ) = struct.unpack_from('>ibIhiqqqhii', raw, batch_start)
            compression = attrs & 0x07
            if compression != 0:
                pos = batch_end
                continue
            rpos = batch_start + 49
            for _ in range(max(0, rec_count)):
                if rpos >= batch_end:
                    break
                rec_len, rpos = _decode_varint(raw, rpos)
                rec_end = rpos + rec_len
                if rec_len < 0 or rec_end > batch_end:
                    break
                cpos = rpos + 1
                ts_delta, cpos = _decode_varint(raw, cpos)
                off_delta, cpos = _decode_varint(raw, cpos)
                k_len, cpos = _decode_varint(raw, cpos)
                if k_len >= 0:
                    key_str = raw[cpos : cpos + k_len].decode('utf-8', errors='replace')
                    cpos += k_len
                else:
                    key_str = ''
                v_len, cpos = _decode_varint(raw, cpos)
                if v_len >= 0:
                    val_b = raw[cpos : cpos + v_len]
                    cpos += v_len
                else:
                    val_b = b''
                hdr_cnt, cpos = _decode_varint(raw, cpos)
                hdr_map: dict[str, str] = {}
                for _h in range(max(0, hdr_cnt)):
                    if cpos >= rec_end:
                        break
                    hk_len, cpos = _decode_varint(raw, cpos)
                    hk = raw[cpos : cpos + hk_len].decode('utf-8', errors='replace') if hk_len >= 0 else ''
                    if hk_len > 0:
                        cpos += hk_len
                    hv_len, cpos = _decode_varint(raw, cpos)
                    if hv_len >= 0:
                        hdr_map[hk] = raw[cpos : cpos + hv_len].decode('utf-8', errors='replace')
                        cpos += hv_len
                rec_ts = base_ts + ts_delta
                out.append(
                    KafkaFetchedRecord(
                        topic=topic,
                        partition=partition,
                        offset=base_offset + off_delta,
                        timestamp_ms=rec_ts if rec_ts > 0 else _extract_payload_send_time_ms(val_b),
                        key=key_str,
                        value_bytes=val_b,
                        headers=hdr_map,
                    )
                )
                rpos = rec_end
        pos = batch_end
    return out


class KafkaWireError(RuntimeError):
    """Kafka 二进制协议层异常。"""


class _ProduceOutcomeUnknown(KafkaWireError):
    """写入已开始，未收到明确回执。Outbox 必须保留待核，禁止自动重发。"""


class _ProduceTimeout(TimeoutError, _ProduceOutcomeUnknown):
    """保留 RPC 超时的调用方捕获契约，同时让队列区分写前和写后超时。"""


class _ProduceNotSent(ConnectionError):
    """写请求尚未发出（建连或协议协商超时）。可安全刷新元数据换 leader 重试。"""


def _parse_bootstrap_host_port(bootstrap_servers: str) -> tuple[str, int]:
    first = str(bootstrap_servers or '127.0.0.1:9092').split(',')[0].strip()
    if '://' in first:
        first = first.split('://', 1)[1]
    if ':' in first:
        h, p = first.rsplit(':', 1)
        return h.strip().strip('[]') or '127.0.0.1', int(p)
    return first or '127.0.0.1', 9092


@dataclasses.dataclass
class KafkaNegotiatedPlan:
    """根据 Broker `ApiVersions` 与兼容策略保守选定的各 API 版本组合。"""
    compat_mode: str
    metadata_version: int       # 0 (Kafka 0.8~3.8 通用保守默认) 或 4 (Kafka 0.11~4.x)
    produce_version: int        # 0 (magic=0, 0.8/0.9), 2 (magic=1, 0.10.x), 3 (magic=2, 0.11~4.x)
    list_offsets_version: int   # 0 (0.8~0.10.0), 1 (0.10.1~3.8 通用保守默认), 2 (0.11~4.x)
    fetch_version: int          # 0 (0.8/0.9), 2 (0.10.x~3.8), 4 (0.11~4.x)
    broker_ranges: dict[int, tuple[int, int]]


def select_conservative_api_plan(
    api_ranges: dict[int, tuple[int, int]] | None,
    *,
    compat_mode: str = 'auto',
) -> KafkaNegotiatedPlan:
    """保守优先的协议版本选择器：
    - `compat_mode='0.9'` : 强制使用 Kafka 0.8/0.9 协议集 (Metadata v0, Produce v0 magic=0, ListOffsets v0, Fetch v0)
    - `compat_mode='0.10'` / `'legacy'` / `'conservative'`: 优先使用 Kafka 0.10 经典协议集
      (Metadata v0, Produce v2 magic=1, ListOffsets v1, Fetch v2)，若新版 Broker 已移除旧版（如 Kafka 4.0 `min_v > 2`）则自动向上兼容至最低可用版本！
    - `compat_mode='auto'` (默认):
      * Metadata / ListOffsets 保守选用所有支持范围内的最低完备版本（`Metadata v0`, `ListOffsets v1`）；
      * Produce / Fetch 在 Broker 原生支持 `v2` (0.10.x) 时自动使用 `Produce v2 (magic=1)` / `Fetch v2`，
        在支持 `v3`/`v4` 时使用 `RecordBatch v2` 并在遇到旧日志格式 (`err=43`) 时自动降级至 `Produce v2`！
    """
    mode = str(compat_mode or 'auto').strip().lower()
    ranges = dict(api_ranges or {})

    def _pick(api_key: int, preferred_order: list[int], fallback: int) -> int:
        rng = ranges.get(api_key)
        if not rng:
            return fallback
        lo, hi = rng
        for v in preferred_order:
            if lo <= v <= hi:
                return v
        return fallback

    if mode in ('0.8', '0.9'):
        return KafkaNegotiatedPlan(
            compat_mode=mode,
            metadata_version=_pick(3, [0, 4], 0),
            produce_version=_pick(0, [0, 2, 3], 0),
            list_offsets_version=_pick(2, [0, 1, 2], 0),
            fetch_version=_pick(1, [0, 2, 4], 0),
            broker_ranges=ranges,
        )

    if mode in ('0.10', 'legacy', 'conservative'):
        return KafkaNegotiatedPlan(
            compat_mode=mode,
            metadata_version=_pick(3, [0, 4], 0),
            produce_version=_pick(0, [2, 0, 3], 2),
            list_offsets_version=_pick(2, [1, 0, 2], 1),
            fetch_version=_pick(1, [2, 0, 4], 2),
            broker_ranges=ranges,
        )

    if mode in ('0.11', 'modern', 'v2'):
        return KafkaNegotiatedPlan(
            compat_mode=mode,
            metadata_version=_pick(3, [4, 0], 4),
            produce_version=_pick(0, [3, 2, 0], 3),
            list_offsets_version=_pick(2, [2, 1, 0], 2),
            fetch_version=_pick(1, [4, 2, 0], 4),
            broker_ranges=ranges,
        )

    # auto：Metadata 优先保守通用的 v0，ListOffsets 优先保守通用的 v1；
    # Produce/Fetch 自适应：旧版 0.9/0.10 自动走 v0/v2，0.11~4.x 走 v3/v4 并支持 err=43 动态回退 v2
    if not ranges:
        # ApiVersions 不可用（如 Kafka 0.8 / 0.9）：回退最保守协议集
        return KafkaNegotiatedPlan(
            compat_mode='auto_fallback_0.9',
            metadata_version=0,
            produce_version=0,
            list_offsets_version=0,
            fetch_version=0,
            broker_ranges={},
        )

    return KafkaNegotiatedPlan(
        compat_mode='auto',
        metadata_version=_pick(3, [0, 4], 0),
        produce_version=_pick(0, [3, 2, 0], 2),
        list_offsets_version=_pick(2, [1, 2, 0], 1),
        fetch_version=_pick(1, [4, 2, 0], 2),
        broker_ranges=ranges,
    )


class _KafkaTcpConn:
    def __init__(
        self,
        host: str,
        port: int,
        *,
        client_id: str = 'huaxia-mq',
        timeout_s: float = 8.0,
        protocol_compat: str | None = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.client_id = client_id
        self.timeout_s = float(timeout_s)
        self.protocol_compat = (
            protocol_compat
            if protocol_compat is not None
            else (os.environ.get('KAFKA_PROTOCOL_COMPAT') or 'auto')
        ).strip().lower()
        self._sock: socket.socket | None = None
        self._corr = 0
        self._lock = threading.Lock()
        self._plan: KafkaNegotiatedPlan | None = None
        self._last_io_mono: float = 0.0
        self._max_idle_s: float = 120.0

    def close(self) -> None:
        with self._lock:
            self._close_unlocked()

    def _close_unlocked(self) -> None:
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None
        self._last_io_mono = 0.0

    def _is_conn_stale_or_closed_unlocked(self) -> bool:
        if self._sock is None:
            return True
        if self._last_io_mono > 0.0 and (time.monotonic() - self._last_io_mono) > self._max_idle_s:
            return True
        msg_peek = getattr(socket, 'MSG_PEEK', 0)
        if msg_peek:
            try:
                prev_timeout = self._sock.gettimeout()
            except (AttributeError, TypeError):
                return False
            except OSError:
                return True
            try:
                self._sock.setblocking(False)
                peeked = self._sock.recv(1, msg_peek)
                if peeked == b'':
                    return True
            except BlockingIOError:
                return False
            except (AttributeError, TypeError):
                return False
            except OSError:
                return True
            finally:
                try:
                    self._sock.settimeout(prev_timeout)
                except OSError:
                    return True
        return False

    def _ensure_sock_unlocked(self) -> socket.socket:
        if self._sock is not None and self._is_conn_stale_or_closed_unlocked():
            self._close_unlocked()
        if self._sock is None:
            s = socket.create_connection((self.host, self.port), timeout=self.timeout_s)
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._sock = s
            self._last_io_mono = time.monotonic()
        return self._sock

    @staticmethod
    def _recv_exact(sock: socket.socket, n: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < n:
            part = sock.recv(n - len(chunks))
            if not part:
                raise ConnectionError('KAFKA_SOCKET_EOF')
            chunks.extend(part)
        return bytes(chunks)

    def rpc(self, api_key: int, api_version: int, body: bytes) -> bytes:
        with self._lock:
            last_exc: Exception | None = None
            for attempt in range(2):
                producing = False
                try:
                    sock = self._ensure_sock_unlocked()
                    self._corr = (self._corr + 1) & 0x7FFFFFFF
                    corr = self._corr
                    hdr = struct.pack('>hhi', api_key, api_version, corr) + _pack_kstr(self.client_id)
                    payload = hdr + body
                    frame = struct.pack('>i', len(payload)) + payload
                    producing = api_key == 0
                    sock.sendall(frame)
                    raw_len = self._recv_exact(sock, 4)
                    (resp_len,) = struct.unpack('>i', raw_len)
                    if resp_len < 4 or resp_len > 64 * 1024 * 1024:
                        raise KafkaWireError(f'INVALID_RESPONSE_LEN:{resp_len}')
                    resp = self._recv_exact(sock, resp_len)
                    (resp_corr,) = struct.unpack_from('>i', resp, 0)
                    if resp_corr != corr:
                        raise KafkaWireError(f'CORRELATION_MISMATCH:{resp_corr}!={corr}')
                    self._last_io_mono = time.monotonic()
                    return resp[4:]
                except KafkaWireError as exc:
                    # 响应帧错位后连接已不可信，立即关闭，防止残留字节毒化后续全部 RPC。
                    self._close_unlocked()
                    if producing:
                        raise _ProduceOutcomeUnknown(f'KAFKA_PRODUCE_UNKNOWN:{exc}') from exc
                    raise
                except (OSError, ConnectionError, TimeoutError) as exc:
                    last_exc = exc
                    self._close_unlocked()
                    if producing:
                        # 写请求已发出（含超时），结果未知，交由 Outbox 登记待核。
                        raise _ProduceOutcomeUnknown(f'KAFKA_PRODUCE_UNKNOWN:{type(exc).__name__}') from exc
                    if api_key == 0 and isinstance(exc, TimeoutError):
                        # 尚未发出写请求的连接超时：不在同一 Broker 上再等一轮，由调用方刷新元数据换 leader。
                        raise _ProduceNotSent(f'KAFKA_PRODUCE_NOT_SENT:{type(exc).__name__}') from exc
                    if attempt == 0:
                        time.sleep(0.05)
            assert last_exc is not None
            raise last_exc

    def fetch_api_versions(self) -> tuple[int, dict[int, tuple[int, int]]]:
        """发送 `ApiVersions v0` (Kafka 0.10.0 ~ 4.x 全支持)，解析 Broker 支持的 `{api_key: (min_v, max_v)}`。"""
        resp = self.rpc(18, 0, b'')
        if len(resp) < 6:
            return -1, {}
        err_code, count = struct.unpack_from('>hi', resp, 0)
        if err_code != 0 or count < 0:
            return err_code, {}
        pos = 6
        ranges: dict[int, tuple[int, int]] = {}
        for _ in range(count):
            if pos + 6 > len(resp):
                break
            k, min_v, max_v = struct.unpack_from('>hhh', resp, pos)
            pos += 6
            ranges[int(k)] = (int(min_v), int(max_v))
        return 0, ranges

    def get_plan(self, *, force_refresh: bool = False) -> KafkaNegotiatedPlan:
        if self._plan is not None and not force_refresh:
            return self._plan
        try:
            err_code, ranges = self.fetch_api_versions()
            if err_code != 0:
                ranges = {}
        except (KafkaWireError, struct.error):
            # 超旧版 Kafka 0.8/0.9 不认识 ApiVersions Key=18 时可能直接断开，安全重连并回退 0.9 保守集
            self.close()
            ranges = {}
        plan = select_conservative_api_plan(ranges, compat_mode=self.protocol_compat)
        self._plan = plan
        return plan

    def downgrade_produce_to_legacy(self) -> KafkaNegotiatedPlan:
        """当存量集群 Topic 配置 `message.format.version=0.10` 返回 `err=43` 时，动态降级到 `Produce v2 (magic=1)`。"""
        plan = self.get_plan()
        p_rng = plan.broker_ranges.get(0, (0, 2))
        fallback_p = 2 if p_rng[0] <= 2 <= p_rng[1] else 0
        self._plan = dataclasses.replace(plan, produce_version=fallback_p)
        return self._plan


_Broker = tuple[str, int]
_PartitionRoutes = dict[int, _Broker | None]
_LEADER_ERRORS = (3, 5, 6, 8, 74, 75)
_T = TypeVar('_T')


class _LeaderChanged(KafkaWireError):
    """当前分区需要重新查询 leader。"""


def _request_topic_metadata(
    conn: _KafkaTcpConn, topics: list[str], *, meta_version: int,
) -> tuple[dict[int, _Broker], dict[str, _PartitionRoutes]]:
    """解析 Metadata v0/v4。选主中的分区也占用其原哈希槽，不能把同一键改投到别的分区。"""
    if not topics:
        return {}, {}
    body = bytearray(struct.pack('>i', len(topics)))
    for t in topics:
        body.extend(_pack_kstr(t))
    if meta_version >= 4:
        body.extend(struct.pack('>b', 1))  # allow_auto_topic_creation = True

    resp = conn.rpc(3, meta_version, bytes(body))
    pos = 4 if meta_version >= 3 else 0  # throttle_time_ms added in Metadata v3
    (broker_cnt,) = struct.unpack_from('>i', resp, pos)
    pos += 4
    brokers: dict[int, _Broker] = {}
    for _ in range(max(0, broker_cnt)):
        (node_id,) = struct.unpack_from('>i', resp, pos)
        host, pos = _unpack_kstr(resp, pos + 4)
        (port,) = struct.unpack_from('>i', resp, pos)
        pos += 4
        if host and 0 < port <= 65535:
            brokers[node_id] = (host, port)
        if meta_version >= 1:
            _, pos = _unpack_kstr(resp, pos)  # rack (v1+)
    if meta_version >= 2:
        _, pos = _unpack_kstr(resp, pos)  # cluster_id (v2+)
    if meta_version >= 1:
        pos += 4  # controller_id (v1+)

    (t_cnt,) = struct.unpack_from('>i', resp, pos)
    pos += 4
    result: dict[str, _PartitionRoutes] = {}
    for _ in range(max(0, t_cnt)):
        (t_err,) = struct.unpack_from('>h', resp, pos)
        pos += 2
        tname, pos = _unpack_kstr(resp, pos)
        if meta_version >= 1:
            pos += 1  # is_internal (v1+)
        (p_cnt,) = struct.unpack_from('>i', resp, pos)
        pos += 4
        routes: _PartitionRoutes = {}
        for _p in range(max(0, p_cnt)):
            p_err, p_idx, leader_id, rep_cnt = struct.unpack_from('>hiii', resp, pos)
            pos += 14 + 4 * max(0, rep_cnt)
            (isr_cnt,) = struct.unpack_from('>i', resp, pos)
            pos += 4 + 4 * max(0, isr_cnt)
            if meta_version >= 5:
                (off_cnt,) = struct.unpack_from('>i', resp, pos)
                pos += 4 + 4 * max(0, off_cnt)
            # Metadata v0 在任一副本离线时可能返回 9 (REPLICA_NOT_AVAILABLE)。
            # 若仍有明确可寻址的 leader，生产和消费可继续走该节点。
            routes[p_idx] = brokers.get(leader_id) if p_err in (0, 9) and leader_id >= 0 else None
        if tname and t_err == 0:
            result[tname] = routes
    return brokers, result


class _KafkaCluster:
    """每个 Broker 独立协商协议和复用连接，元数据入口可在种子和已发现节点间切换。"""

    def __init__(
        self, bootstrap_servers: str, *, client_id: str, timeout_s: float, protocol_compat: str | None,
    ) -> None:
        seeds = [_parse_bootstrap_host_port(s) for s in str(bootstrap_servers or '').split(',') if s.strip()]
        self._seeds = list(dict.fromkeys(seeds or [_parse_bootstrap_host_port('')]))
        self.bootstrap_servers = ','.join(f'{host}:{port}' for host, port in self._seeds)
        self._conn_options: dict[str, Any] = dict(
            client_id=client_id, timeout_s=timeout_s, protocol_compat=protocol_compat,
        )
        self._brokers: list[_Broker] = []
        self._connections: dict[_Broker, _KafkaTcpConn] = {}
        self._meta_lock = threading.Lock()
        self._conn = self._connection(self._seeds[0])

    def _connection(self, address: _Broker) -> _KafkaTcpConn:
        with self._meta_lock:
            if address not in self._connections:
                self._connections[address] = _KafkaTcpConn(*address, **self._conn_options)
            return self._connections[address]

    def close(self) -> None:
        with self._meta_lock:
            conns = list(self._connections.values())
        for conn in conns:
            conn.close()

    def _on_available_broker(self, request: Callable[[_KafkaTcpConn], _T]) -> _T:
        with self._meta_lock:
            current = (self._conn.host, self._conn.port)
            candidates = dict.fromkeys([current, *self._seeds, *self._brokers])
        for address in candidates:
            conn = self._connection(address)
            try:
                result = request(conn)
            except OSError as exc:
                last_error = exc
                continue
            with self._meta_lock:
                self._conn = conn
            return result
        raise last_error

    def negotiated_plan(self) -> KafkaNegotiatedPlan:
        return self._on_available_broker(lambda conn: conn.get_plan())

    def _metadata(self, topics: list[str]) -> dict[str, _PartitionRoutes]:
        brokers, routes = self._on_available_broker(
            lambda conn: _request_topic_metadata(conn, topics, meta_version=conn.get_plan().metadata_version)
        )
        with self._meta_lock:
            self._brokers = list(brokers.values())
        return routes


class PureKafkaProducer(_KafkaCluster):
    """按稳定哈希选分区，向该分区的 leader 写入原始报文和真实发送时间。"""

    def __init__(
        self,
        bootstrap_servers: str,
        *,
        client_id: str = 'huaxia-producer',
        timeout_s: float = 8.0,
        protocol_compat: str | None = None,
    ) -> None:
        super().__init__(bootstrap_servers, client_id=client_id, timeout_s=timeout_s, protocol_compat=protocol_compat)
        self._topic_routes: dict[str, tuple[float, _PartitionRoutes]] = {}

    def probe(self) -> dict[str, Any]:
        try:
            err_code, ranges = self._on_available_broker(lambda conn: conn.fetch_api_versions())
            if err_code == 0 and ranges:
                plan = select_conservative_api_plan(ranges, compat_mode=self._conn.protocol_compat)
                return {
                    'ok': True,
                    'bootstrap': self.bootstrap_servers,
                    'error_code': 0,
                    'api_count': len(ranges),
                    'negotiated': {
                        'compat_mode': plan.compat_mode,
                        'metadata_v': plan.metadata_version,
                        'produce_v': plan.produce_version,
                        'list_offsets_v': plan.list_offsets_version,
                        'fetch_v': plan.fetch_version,
                    },
                }
            # 若超旧版 Kafka 0.8/0.9 不支持 ApiVersions，尝试保守 Metadata v0 空请求探测连通性
            self._conn.close()
            resp = self._on_available_broker(lambda conn: conn.rpc(3, 0, struct.pack('>i', 0)))
            (broker_cnt,) = struct.unpack_from('>i', resp, 0)
            return {
                'ok': broker_cnt >= 0,
                'bootstrap': self.bootstrap_servers,
                'error_code': 0,
                'api_count': 0,
                'negotiated': {'compat_mode': 'legacy_0.9', 'metadata_v': 0, 'produce_v': 0},
            }
        except Exception as exc:  # noqa: BLE001
            self._conn.close()
            return {'ok': False, 'bootstrap': self.bootstrap_servers, 'error': f'{type(exc).__name__}:{exc}'}

    def _routes_for_topic(self, topic: str) -> _PartitionRoutes:
        with self._meta_lock:
            cached = self._topic_routes.get(topic)
            if cached and time.monotonic() < cached[0]:
                return cached[1]
        for attempt in range(8):
            routes = self._metadata([topic]).get(topic)
            if routes and any(routes.values()):
                with self._meta_lock:
                    self._topic_routes[topic] = (time.monotonic() + 60, routes)
                return routes
            time.sleep(0.15 * (attempt + 1))
        raise KafkaWireError(f'KAFKA_TOPIC_NOT_READY:{topic}')

    def ensure_topic_partitions(self, topic: str) -> list[int]:
        return sorted(part for part, leader in self._routes_for_topic(topic).items() if leader is not None)

    @staticmethod
    def _build_produce_request(
        *,
        produce_version: int,
        topic: str,
        part_idx: int,
        key_b: bytes | None,
        raw_payload_bytes: bytes,
        send_time_ms: int,
        headers: list[tuple[str, bytes]] | None,
    ) -> bytes:
        if produce_version >= 3:
            batch_bytes = build_record_batch_v2(
                key_bytes=key_b,
                value_bytes=raw_payload_bytes,
                timestamp_ms=int(send_time_ms),
                headers=headers,
            )
            # Produce v3+: transactional_id=None(-1), acks=1, timeout_ms=10000
            prefix = struct.pack('>hhi', -1, 1, 10000)
        elif produce_version == 2:
            batch_bytes = build_legacy_message_set(
                key_bytes=key_b,
                value_bytes=raw_payload_bytes,
                timestamp_ms=int(send_time_ms),
                magic=1,
            )
            # Produce v0..v2: acks=1, timeout_ms=10000 (无 transactional_id)
            prefix = struct.pack('>hi', 1, 10000)
        else:
            batch_bytes = build_legacy_message_set(
                key_bytes=key_b,
                value_bytes=raw_payload_bytes,
                timestamp_ms=int(send_time_ms),
                magic=0,
            )
            prefix = struct.pack('>hi', 1, 10000)

        return (
            prefix
            + struct.pack('>i', 1)
            + _pack_kstr(topic)
            + struct.pack('>i', 1)
            + struct.pack('>ii', part_idx, len(batch_bytes))
            + batch_bytes
        )

    def send_immutable(
        self,
        topic: str,
        partition_key: str,
        raw_payload_bytes: bytes,
        *,
        send_time_ms: int,
        headers: list[tuple[str, bytes]] | None = None,
    ) -> dict[str, Any]:
        """发送不可变字节到指定 Topic，返回 `{topic, partition, offset, produce_version}`。"""
        try:
            routes = self._routes_for_topic(topic)
        except (TimeoutError, OSError) as route_exc:
            raise _ProduceNotSent(f'KAFKA_PRODUCE_NOT_SENT:{type(route_exc).__name__}') from route_exc
        parts = sorted(routes)
        key_b = partition_key.encode('utf-8') if partition_key else None
        part_idx = parts[0] if (len(parts) == 1 or not key_b) else parts[crc32c(key_b) % len(parts)]

        for attempt in range(4):
            address = routes.get(part_idx)
            try:
                if address is None:
                    raise _LeaderChanged(f'KAFKA_NO_LEADER:{topic}:{part_idx}')
                conn = self._connection(address)
                try:
                    p_ver = conn.get_plan().produce_version
                except TimeoutError as plan_exc:
                    # ApiVersions 协商超时时写请求尚未发出，可换 leader 重试。
                    raise _ProduceNotSent(f'KAFKA_PRODUCE_NOT_SENT:{type(plan_exc).__name__}') from plan_exc
                req_body = self._build_produce_request(
                    produce_version=p_ver,
                    topic=topic,
                    part_idx=part_idx,
                    key_b=key_b,
                    raw_payload_bytes=raw_payload_bytes,
                    send_time_ms=send_time_ms,
                    headers=headers,
                )
                try:
                    resp = conn.rpc(0, p_ver, req_body)
                except TimeoutError as exc:
                    raise _ProduceTimeout(*exc.args) from exc
            except (_ProduceOutcomeUnknown, _LeaderChanged, OSError) as exc:
                with self._meta_lock:
                    self._topic_routes.pop(topic, None)
                # 只有写请求确定未发出才可换 leader 重试；裸超时与结果未知均可能已写入，不得重发。
                if attempt == 3 or isinstance(exc, (TimeoutError, _ProduceOutcomeUnknown)):
                    raise
                time.sleep(0.2)
                try:
                    routes = self._routes_for_topic(topic)
                except (TimeoutError, OSError) as route_exc:
                    raise _ProduceNotSent(f'KAFKA_PRODUCE_NOT_SENT:{type(route_exc).__name__}') from route_exc
                continue
            try:
                (t_cnt,) = struct.unpack_from('>i', resp, 0)
                if t_cnt != 1:
                    raise _ProduceOutcomeUnknown('KAFKA_PRODUCE_EMPTY_RESPONSE')
                _tname, pos = _unpack_kstr(resp, 4)
                (p_cnt,) = struct.unpack_from('>i', resp, pos)
                pos += 4
                if p_cnt != 1:
                    raise _ProduceOutcomeUnknown('KAFKA_PRODUCE_NO_PARTITION_RESPONSE')
                if p_ver >= 2:
                    r_part, err_code, base_offset, _append_ts = struct.unpack_from('>ihqq', resp, pos)
                else:
                    r_part, err_code, base_offset = struct.unpack_from('>ihq', resp, pos)
            except struct.error as exc:
                raise _ProduceOutcomeUnknown('KAFKA_PRODUCE_TRUNCATED_RESPONSE') from exc
            if _tname != topic or r_part != part_idx:
                raise _ProduceOutcomeUnknown('KAFKA_PRODUCE_PARTITION_MISMATCH')
            if err_code in (7, 20):  # REQUEST_TIMED_OUT / NOT_ENOUGH_REPLICAS_AFTER_APPEND
                raise _ProduceOutcomeUnknown(f'KAFKA_PRODUCE_UNKNOWN:code={err_code}')
            if err_code == 0:
                return {'topic': topic, 'partition': r_part, 'offset': base_offset, 'produce_version': p_ver}
            if err_code in (35, 43) and p_ver >= 3:
                # UNSUPPORTED_VERSION (35) 或 UNSUPPORTED_FOR_MESSAGE_FORMAT (43)：自动降级为 Produce v2 (magic=1)
                conn.downgrade_produce_to_legacy()
                continue
            if err_code in _LEADER_ERRORS:
                with self._meta_lock:
                    self._topic_routes.pop(topic, None)
                if attempt < 3:
                    time.sleep(0.2)
                    try:
                        routes = self._routes_for_topic(topic)
                    except (TimeoutError, OSError) as route_exc:
                        raise _ProduceNotSent(f'KAFKA_PRODUCE_NOT_SENT:{type(route_exc).__name__}') from route_exc
                    continue
            raise KafkaWireError(f'KAFKA_PRODUCE_ERROR:code={err_code},topic={topic},ver={p_ver}')
        raise KafkaWireError(f'KAFKA_PRODUCE_EXHAUSTED:{topic}')


class PureKafkaConsumer(_KafkaCluster):
    """零依赖全版本兼容多 Topic Kafka 消费者（兼容 Kafka 0.9/0.10 ~ 3.8+/4.x）。"""

    def __init__(
        self,
        bootstrap_servers: str,
        topics: list[str],
        *,
        auto_offset_reset: str = 'earliest',
        client_id: str = 'huaxia-ws-consumer',
        timeout_s: float = 8.0,
        protocol_compat: str | None = None,
    ) -> None:
        super().__init__(bootstrap_servers, client_id=client_id, timeout_s=timeout_s, protocol_compat=protocol_compat)
        self.topics = [t.strip() for t in topics if t and t.strip()]
        self.auto_offset_reset = auto_offset_reset
        self._offsets: dict[tuple[str, int], int] = {}
        self._lock = threading.Lock()

    def _discover_partitions(self) -> dict[_Broker, dict[str, list[int]]]:
        groups: dict[_Broker, dict[str, list[int]]] = {}
        for topic, routes in self._metadata(self.topics).items():
            for part, address in sorted(routes.items()):
                if address is not None:
                    groups.setdefault(address, {}).setdefault(topic, []).append(part)
        return groups

    @staticmethod
    def _check_partition_error(err_code: int, api: str, topic: str, partition: int) -> None:
        if err_code:
            error = _LeaderChanged if err_code in _LEADER_ERRORS else KafkaWireError
            raise error(f'KAFKA_{api}_ERROR:code={err_code},topic={topic},partition={partition}')

    def _query_initial_offset(self, conn: _KafkaTcpConn, topic: str, partition: int) -> int:
        ts_code = -2 if self.auto_offset_reset == 'earliest' else -1
        lo_ver = conn.get_plan().list_offsets_version
        # v0 须传 max_num_offsets。v2 增加 isolation_level 和响应节流时间。
        prefix = struct.pack('>ibi', -1, 0, 1) if lo_ver == 2 else struct.pack('>ii', -1, 1)
        body = prefix + _pack_kstr(topic) + struct.pack('>iiq', 1, partition, ts_code)
        if lo_ver == 0:
            body += struct.pack('>i', 1)
        resp = conn.rpc(2, lo_ver, body)
        pos = 4 if lo_ver == 2 else 0
        (t_cnt,) = struct.unpack_from('>i', resp, pos)
        if t_cnt <= 0:
            raise KafkaWireError('KAFKA_LIST_OFFSETS_EMPTY_RESPONSE')
        name, pos = _unpack_kstr(resp, pos + 4)
        (p_cnt,) = struct.unpack_from('>i', resp, pos)
        if p_cnt <= 0:
            raise KafkaWireError('KAFKA_LIST_OFFSETS_NO_PARTITION_RESPONSE')
        p_idx, err_code = struct.unpack_from('>ih', resp, pos + 4)
        if name != topic or p_idx != partition:
            raise KafkaWireError('KAFKA_LIST_OFFSETS_PARTITION_MISMATCH')
        self._check_partition_error(err_code, 'LIST_OFFSETS', topic, partition)
        if lo_ver == 0:
            (off_cnt,) = struct.unpack_from('>i', resp, pos + 10)
            if off_cnt <= 0:
                return 0
            (offset,) = struct.unpack_from('>q', resp, pos + 14)
        else:
            _ts, offset = struct.unpack_from('>qq', resp, pos + 10)
        return max(0, offset)

    def _fetch_group(
        self, conn: _KafkaTcpConn, topic_parts: dict[str, list[int]],
        offsets: dict[tuple[str, int], int], max_wait_ms: int,
    ) -> list[KafkaFetchedRecord]:
        f_ver = conn.get_plan().fetch_version
        if f_ver >= 4:
            # Fetch v4: replica_id=-1, max_wait_ms, min_bytes=1, max_bytes=4MiB, isolation_level=0
            req = bytearray(struct.pack('>iiiib', -1, int(max_wait_ms), 1, 4 * 1024 * 1024, 0))
        else:
            # Fetch v0 / v2 (Kafka 0.8 ~ 0.10.x ~ 3.8): replica_id=-1, max_wait_ms, min_bytes=1
            req = bytearray(struct.pack('>iii', -1, int(max_wait_ms), 1))

        req.extend(struct.pack('>i', len(topic_parts)))
        for t, parts in topic_parts.items():
            req.extend(_pack_kstr(t))
            req.extend(struct.pack('>i', len(parts)))
            for p in parts:
                req.extend(struct.pack('>iqi', p, offsets[(t, p)], 2 * 1024 * 1024))

        resp = conn.rpc(1, f_ver, bytes(req))
        pos = 4 if f_ver >= 1 else 0  # throttle_time_ms exists in FetchResponse v1+
        (t_cnt,) = struct.unpack_from('>i', resp, pos)
        pos += 4
        records: list[KafkaFetchedRecord] = []
        for _ in range(max(0, t_cnt)):
            tname, pos = _unpack_kstr(resp, pos)
            (p_cnt,) = struct.unpack_from('>i', resp, pos)
            pos += 4
            for _p in range(max(0, p_cnt)):
                if f_ver >= 4:
                    p_idx, err_code, _hw, _lso, aborted_cnt = struct.unpack_from('>ihqqi', resp, pos)
                    pos += 26
                    if aborted_cnt > 0:
                        pos += 16 * aborted_cnt
                else:
                    p_idx, err_code, _hw = struct.unpack_from('>ihq', resp, pos)
                    pos += 14
                rec_bytes, pos = _unpack_kbytes(resp, pos)
                if not tname or p_idx not in topic_parts.get(tname, ()):
                    raise KafkaWireError('KAFKA_FETCH_PARTITION_MISMATCH')
                if err_code == 1:  # OFFSET_OUT_OF_RANGE
                    offsets[(tname, p_idx)] = self._query_initial_offset(conn, tname, p_idx)
                    continue
                self._check_partition_error(err_code, 'FETCH', tname, p_idx)
                if rec_bytes:
                    cur_off = offsets.get((tname, p_idx), 0)
                    decoded = decode_record_batches(tname, p_idx, rec_bytes)
                    for rec in decoded:
                        if rec.offset >= cur_off:
                            records.append(rec)
                        if rec.offset + 1 > offsets.get((tname, p_idx), 0):
                            offsets[(tname, p_idx)] = rec.offset + 1

        return records

    def poll(self, *, max_wait_ms: int = 200) -> list[KafkaFetchedRecord]:
        """按 leader 分组拉取，整批可返回后才推进消费位点。"""
        with self._lock:
            deadline = time.monotonic() + max_wait_ms / 1000
            for attempt in range(3):
                groups = self._discover_partitions()
                records: list[KafkaFetchedRecord] = []
                offsets = self._offsets.copy()
                try:
                    for i, (address, topic_parts) in enumerate(groups.items()):
                        conn = self._connection(address)
                        for topic, parts in topic_parts.items():
                            for part in parts:
                                key = (topic, part)
                                if key not in offsets:
                                    # 初始位点成功后即固定，重试 latest 时不能跳过期间新到达的数据。
                                    initial = self._query_initial_offset(conn, topic, part)
                                    self._offsets[key] = offsets[key] = initial
                        remaining = max(0, int((deadline - time.monotonic()) * 1000))
                        wait = 0 if records else remaining // (len(groups) - i)
                        records.extend(self._fetch_group(conn, topic_parts, offsets, wait))
                except (_LeaderChanged, OSError):
                    if attempt == 2:
                        raise
                    time.sleep(0.05)
                    continue
                self._offsets = offsets
                break

        # 严格按照消息发送时间 sendTime (timestamp_ms) 升序消费，同毫秒内按 offset 保序
        records.sort(key=lambda r: (r.timestamp_ms, r.offset, r.topic))
        return records
