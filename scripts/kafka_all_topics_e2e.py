#!/usr/bin/env python3
"""msg_receiver 全部 Kafka topic 端到端实测（真实 HTTP 接收服务 + 真实 Kafka Broker）。

覆盖 topic（默认名，可被 MQ_TOPIC_* 覆盖）：
  现券  quebee.inquiry / quebee.quote_new / quebee.deal_details
  资金  huaxia.repo.deal（含 MQ_TOPIC_REPO_DEAL / MQ_TOPIC_REPO 兼容）/ huaxia.repo.quote /
        huaxia.repo.collateral.match / huaxia.repo.collateral.verify / huaxia.repo.message（原始消息即收即写）
  暂存  huaxia.parse.bond / huaxia.parse.repo（route=staging，只进 hx_mq_outbox，绝不外发，只校验 DB）

阶段：
  A  PUBLIC_ONLY=1 + API key / 签名，经 POST /v1/messages、POST /v1/files 驱动现券与资金会话；逐 topic 消费断言；
     同时验 X-Request-ID、500 INTERNAL_ERROR 脱敏、[ACCESS] 日志、X-Huaxia-Signature 不校验时间戳新鲜度
  B  同库重启为 PUBLIC_ONLY=0（仅测试环境），读 /v1/mq/messages、/v1/mq/outbox 统计；并发 drain 竞态探测
  C  publish-before-persist：Kafka 不可达时先落 hx_mq_outbox（retry_pending）；恢复后
     auto  ：后台自动补投（MQ_OUTBOX_RETRY_INTERVAL_S 默认 5s），不调 drain，最终每个 mq_message_id 恰好 1 条；
     manual：MQ_OUTBOX_RETRY_INTERVAL_S=0，恢复后手工 /v1/mq/drain，drained == 积压条数
  D  资金成交 topic 兼容：MQ_TOPIC_REPO（旧单 topic）与 MQ_TOPIC_REPO_DEAL（显式）优先级

用法（WSL）：
  /home/anlin/.venvs/huaxia/bin/python scripts/kafka_all_topics_e2e.py --bootstrap 127.0.0.1:9092 --port 28281
  --phases A,B,C,D   选择阶段（默认全部）
  --dry-run          不连 Kafka，只打印 outbox 中 staged 的报文（校准语料用）
输出：outputs/kafka_e2e/<run_tag>/summary.json、kafka_records.jsonl、outbox_*.json、receiver 日志。
只读仓库源码，不修改 huaxia/。不回显任何密钥（密钥为每次运行随机生成）。
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from typing import Any, Callable
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

SPOT_TOPICS = ['quebee.inquiry', 'quebee.quote_new', 'quebee.deal_details']
REPO_TOPICS = [
    'huaxia.repo.deal',
    'huaxia.repo.quote',
    'huaxia.repo.collateral.match',
    'huaxia.repo.collateral.verify',
    'huaxia.repo.message',
]
ALL_TOPICS = SPOT_TOPICS + REPO_TOPICS
STAGING_TOPICS = ['huaxia.parse.bond', 'huaxia.parse.repo']
COMPAT_LEGACY_TOPIC = 'huaxia.repo.deal.e2e-legacy'
COMPAT_EXPLICIT_TOPIC = 'huaxia.repo.deal.e2e-explicit'

HEX32 = re.compile(r'^[0-9a-f]{32}$')
REPO_ID_RE = re.compile(r'^(QT|INQ|DL|CM|CV)-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}$')
EVENT_ID_RE = re.compile(r'^mq-\d{8}-[0-9A-HJKMNP-TV-Z]{6}-\d{4}-[0-9a-f]{6}$')
ISO_TZ = re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{3})?[+-]\d{2}:\d{2}$')

# --------------------------------------------------------------------------------------
# 基础设施
# --------------------------------------------------------------------------------------


class Checks:
    def __init__(self) -> None:
        self.items: list[dict[str, Any]] = []

    def check(self, group: str, name: str, ok: Any, detail: Any = '') -> bool:
        ok_b = bool(ok)
        if not isinstance(detail, (str, int, float, list, dict, type(None))):
            detail = str(detail)
        self.items.append({'group': group, 'name': name, 'ok': ok_b, 'detail': detail})
        tail = ''
        if detail not in ('', None):
            d_s = detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)
            tail = ' -- ' + d_s[:600]
        print(f"[{'PASS' if ok_b else 'FAIL'}] {group} :: {name}{tail}", flush=True)
        return ok_b

    def note(self, group: str, name: str, detail: Any) -> None:
        self.items.append({'group': group, 'name': name, 'ok': None, 'detail': detail})
        d_s = detail if isinstance(detail, str) else json.dumps(detail, ensure_ascii=False)
        print(f'[NOTE] {group} :: {name} -- {d_s[:600]}', flush=True)


_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def http(method: str, url: str, body: Any = None, headers: dict[str, str] | None = None, timeout: float = 30.0):
    data = None
    hdrs = dict(headers or {})
    if isinstance(body, (dict, list)):
        data = json.dumps(body, ensure_ascii=False).encode('utf-8')
        hdrs.setdefault('Content-Type', 'application/json; charset=utf-8')
    elif isinstance(body, (bytes, bytearray)):
        data = bytes(body)
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    try:
        with _OPENER.open(req, timeout=timeout) as resp:
            raw = resp.read()
            code = resp.status
            rh = resp.headers
    except urllib.error.HTTPError as he:
        raw = he.read()
        code = he.code
        rh = he.headers
    try:
        obj = json.loads(raw.decode('utf-8')) if raw else None
    except Exception:  # noqa: BLE001
        obj = raw.decode('utf-8', 'replace')
    lower = {k.lower(): v for k, v in rh.items()}
    return code, lower, obj, rh


class Receiver:
    """以子进程方式真实启动 `python -m huaxia.msg_receiver_service`（干净环境变量，不继承任何 Dify/LLM 密钥）。"""

    def __init__(self, name: str, data_dir: Path, port: int, env: dict[str, str]) -> None:
        self.name = name
        self.data_dir = data_dir
        self.port = port
        self.env = env
        self.proc: subprocess.Popen | None = None
        self.base = f'http://127.0.0.1:{port}'
        self.log_dir = data_dir / 'logs'

    def start(self, timeout_s: float = 120.0) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        env_file = self.data_dir / f'{self.name}.env'  # 不存在的空 env 文件，避免读到仓库 msg_receiver.env
        if env_file.exists():
            env_file.unlink()
        base_env = {k: os.environ[k] for k in ('PATH', 'HOME', 'LANG', 'LC_ALL', 'TZ', 'USER') if k in os.environ}
        base_env.update({'PYTHONPATH': str(ROOT), 'PYTHONIOENCODING': 'utf-8', 'PYTHONUNBUFFERED': '1'})
        base_env.update(self.env)
        out = open(self.data_dir / f'{self.name}.stdout.log', 'ab')  # noqa: SIM115
        self.proc = subprocess.Popen(
            [sys.executable, '-m', 'huaxia.msg_receiver_service', '--env-file', str(env_file),
             '--host', '127.0.0.1', '--port', str(self.port), '--log-dir', str(self.log_dir)],
            cwd=str(ROOT), env=base_env, stdout=out, stderr=subprocess.STDOUT,
        )
        deadline = time.time() + timeout_s
        while time.time() < deadline:
            if self.proc.poll() is not None:
                tail = (self.data_dir / f'{self.name}.stdout.log').read_text(encoding='utf-8', errors='replace')[-3000:]
                raise RuntimeError(f'receiver {self.name} exited rc={self.proc.returncode}: {tail}')
            try:
                code, _, _, _ = http('OPTIONS', self.base + '/v1/messages', timeout=2)
                if code == 204:
                    return
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.5)
        raise RuntimeError(f'receiver {self.name} not ready in {timeout_s}s')

    def stop(self) -> None:
        if self.proc is None:
            return
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=25)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        self.proc = None

    def read_logs(self) -> str:
        parts = []
        for p in sorted(self.log_dir.glob('*.log*')):
            parts.append(p.read_text(encoding='utf-8', errors='replace'))
        so = self.data_dir / f'{self.name}.stdout.log'
        if so.exists():
            parts.append(so.read_text(encoding='utf-8', errors='replace'))
        return '\n'.join(parts)

    def main_log(self) -> str:
        p = self.log_dir / 'msg-receiver.log'
        return p.read_text(encoding='utf-8', errors='replace') if p.exists() else ''


class Conv:
    """一个私聊会话（OneBot v11 风格单条消息事件构造器）。"""

    def __init__(self, *, tag: str, label: str, self_id: str, peer_id: str, peer_name: str, self_name: str,
                 t0: int, domain: str | None = None) -> None:
        self.tag = tag
        self.label = label
        self.self_id = self_id
        self.peer_id = peer_id
        self.peer_name = peer_name
        self.self_name = self_name
        self.t0 = t0
        self.domain = domain
        self.seq = 0
        self.msgs: dict[str, dict[str, Any]] = {}
        self.events: list[tuple[str, dict]] = []

    @property
    def session_id(self) -> str:
        return f'{self.self_id}:private:{self.peer_id}'

    def ev(self, key: str, text: str, *, sent: bool, reply_to: str | None = None,
           extra_segs: list[dict] | None = None) -> dict:
        self.seq += 1
        t = self.t0 + self.seq * 7
        mid = f'{self.tag}-{self.label}-{key}'
        segs: list[dict] = []
        if reply_to:
            r = self.msgs[reply_to]
            segs.append({'type': 'reply', 'data': {'id': r['mid'], 'text': r['text'], 'time': r['time'], 'user_id': r['user_id']}})
        if text:
            segs.append({'type': 'text', 'data': {'text': text}})
        segs.extend(extra_segs or [])
        uid = self.self_id if sent else self.peer_id
        ev = {
            'post_type': 'message_sent' if sent else 'message',
            'message_type': 'private',
            'sub_type': 'friend',
            'time': t,
            'self_id': self.self_id,
            'message_id': mid,
            'message_seq': self.seq,
            'user_id': uid,
            'sender': {'user_id': uid, 'nickname': self.self_name if sent else self.peer_name},
            'self_name': self.self_name,
            'target_name': self.peer_name,
            'message': segs,
        }
        if sent:
            ev['target_id'] = self.peer_id
        if self.domain:
            ev['domain'] = self.domain
        self.msgs[key] = {'mid': mid, 'text': text, 'time': t, 'user_id': uid, 'seq': self.seq, 'reply_to': reply_to}
        self.events.append((key, ev))
        return ev

    def seq_of(self, message_id: str) -> int | None:
        tail = str(message_id).split(':')[-1]
        for v in self.msgs.values():
            if v['mid'] == tail:
                return v['seq']
        return None

    def key_of(self, message_id: str) -> str | None:
        tail = str(message_id).split(':')[-1]
        for k, v in self.msgs.items():
            if v['mid'] == tail:
                return k
        return None


class KafkaTap:
    """用仓库自带 PureKafkaConsumer 从 earliest 消费，按本次 run_tag（会话号里含 tag）过滤。"""

    def __init__(self, bootstrap: str, topics: list[str], tag: str) -> None:
        from huaxia.kafka_wire import PureKafkaConsumer

        self.consumer = PureKafkaConsumer(bootstrap, topics, auto_offset_reset='earliest', client_id=f'hx-e2e-{tag}')
        self.tag = tag
        self.records: list[dict[str, Any]] = []
        self.seen_total = 0

    def pump(self, seconds: float) -> int:
        end = time.time() + seconds
        got = 0
        while time.time() < end:
            for r in self.consumer.poll(max_wait_ms=300):
                self.seen_total += 1
                sid = str(r.headers.get('session_id') or '')
                if self.tag not in sid and self.tag not in str(r.key or ''):
                    continue
                try:
                    payload = json.loads(r.value_bytes.decode('utf-8'))
                except Exception:  # noqa: BLE001
                    payload = None
                self.records.append({
                    'source': 'kafka',
                    'topic': r.topic,
                    'partition': r.partition,
                    'offset': r.offset,
                    'timestamp_ms': r.timestamp_ms,
                    'key': r.key,
                    'headers': dict(r.headers),
                    'session_id': sid,
                    'mq_id': str(r.headers.get('mq_message_id') or ''),
                    'value_sha256': hashlib.sha256(r.value_bytes).hexdigest(),
                    'payload': payload,
                })
                got += 1
        return got

    def wait_until(self, pred: Callable[[list[dict]], bool], timeout_s: float, idle_s: float = 4.0) -> bool:
        deadline = time.time() + timeout_s
        last_n = -1
        last_change = time.time()
        ok = False
        while time.time() < deadline:
            self.pump(1.0)
            n = len(self.records)
            if n != last_n:
                last_n = n
                last_change = time.time()
            ok = pred(self.records)
            if ok and time.time() - last_change >= idle_s:
                return True
        return ok

    def close(self) -> None:
        try:
            self.consumer.close()
        except Exception:  # noqa: BLE001
            pass


def outbox_rows(db_path: Path, tag: str) -> list[dict[str, Any]]:
    if not db_path.exists():
        return []
    con = sqlite3.connect(str(db_path), timeout=30)
    con.row_factory = sqlite3.Row
    try:
        rows = con.execute(
            'SELECT mq_message_id, event_id, topic, route, parser_service, domain, session_id, session_epoch, turn_no, '
            'message_id, partition_key, send_time_ms, kafka_partition, kafka_offset, payload_json, payload_sha256, '
            'status, attempts, max_attempts, next_retry_at_ms, last_error, created_at, published_at, updated_at '
            'FROM hx_mq_outbox WHERE session_id LIKE ? ORDER BY created_at, rowid',
            (f'%{tag}%',),
        ).fetchall()
    finally:
        con.close()
    out = []
    for r in rows:
        d = dict(r)
        try:
            d['payload'] = json.loads(d['payload_json'])
        except Exception:  # noqa: BLE001
            d['payload'] = None
        out.append(d)
    return out


def rows_as_items(rows: list[dict]) -> list[dict]:
    """dry-run：把 outbox 行转成与 Kafka 记录相同形状的条目。"""
    items = []
    for i, r in enumerate(rows):
        if r['route'] == 'staging':
            continue
        items.append({
            'source': 'outbox',
            'topic': r['topic'],
            'partition': 0,
            'offset': i,
            'timestamp_ms': int(r['send_time_ms'] or 0),
            'key': r['partition_key'],
            'headers': {'mq_message_id': r['mq_message_id'], 'session_id': r['session_id'], 'payload_sha256': r['payload_sha256'],
                        'send_time_ms': str(r['send_time_ms'])},
            'session_id': r['session_id'],
            'mq_id': r['mq_message_id'],
            'value_sha256': hashlib.sha256(str(r['payload_json']).encode('utf-8')).hexdigest(),
            'payload': r['payload'],
        })
    return items


def post_event(base: str, ev: dict, *, api_key: str, mode: str = 'bearer', secret: str = '', collector: str = '',
               ts: str = '1', rid: str | None = None, post_secret: str = '') -> tuple[int, dict, Any]:
    raw = json.dumps(ev, ensure_ascii=False).encode('utf-8')
    hdrs = {'Content-Type': 'application/json; charset=utf-8'}
    if mode == 'bearer':
        hdrs['Authorization'] = f'Bearer {api_key}'
    elif mode == 'x-api-key':
        hdrs['X-API-Key'] = api_key
    elif mode == 'huaxia-sig':
        sig = 'sha256=' + hmac.new(secret.encode(), ts.encode() + b'.' + raw, hashlib.sha256).hexdigest()
        hdrs.update({'X-Huaxia-Timestamp': ts, 'X-Huaxia-Signature': sig, 'X-Huaxia-Collector-Id': collector})
    elif mode == 'x-signature':
        hdrs['X-Signature'] = 'sha1=' + hmac.new(post_secret.encode(), raw, hashlib.sha1).hexdigest()
    if rid:
        hdrs['X-Request-ID'] = rid
    code, lh, obj, _ = http('POST', base + '/v1/messages', raw, hdrs)
    return code, lh, obj


# --------------------------------------------------------------------------------------
# 语料：现券（口径见 docs/现券成交锁定与改成交-开发修改说明.md）与资金（参考 tests 资金全生命周期）
# --------------------------------------------------------------------------------------

TICKET_XY_2000 = '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.19+0 兴银理财 出给 中国'
TICKET_XY_3000 = '【平安】2) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  3000  12.19+0 兴银理财 出给 中国'
TICKET_TBD_3000 = '【平安】2) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  3000  12.19+0 机构待定 出给 中国'


def build_spot_convs(tag: str, t0: int, spot_self: str) -> dict[str, Conv]:
    me = '华夏现券交易员'
    s1 = Conv(tag=tag, label='s1', self_id=spot_self, peer_id='90001', peer_name='国利-张三', self_name=me, t0=t0)
    # 注：23国开1 不在 datasets/es_sync_samples 主数据里，取不到 securityID 时 Quebee 报文不发，所以用 24国开10（240210.IB）
    s1.ev('01', '24国开10 ofr 2.01 2000', sent=True)                # 询价 si-1（我方 ofr）
    s1.ev('02', 'done', sent=False)                                  # 成交 D1 2.01/2000
    s1.ev('03', '量改为3000', sent=True, reply_to='02')              # 引用成交改量 -> D1 量 3000，编号不变
    s1.ev('04', '继续要 95 1000', sent=True, reply_to='02')          # 继续要 -> 新询价 1.95/1000，D1 不动
    s1.ev('05', 'done', sent=False)                                  # 新成交 D2 1.95/1000
    s1.ev('06', '2.01 3000', sent=True)                              # 成交后裸量价，无改口无引用 -> 不改成交

    s2 = Conv(tag=tag, label='s2', self_id=spot_self, peer_id='90002', peer_name='国际-李四', self_name=me, t0=t0)
    s2.ev('01', '24国开10 bid 2.05 1000', sent=True)                 # 询价（我方 bid）
    s2.ev('02', '240210 24国开10 2.05/2.03 5000/5000', sent=False)   # 批量行情 -> quote_new 两边各一条

    s3 = Conv(tag=tag, label='s3', self_id=spot_self, peer_id='90003', peer_name='平安-王五', self_name=me, t0=t0)
    s3.ev('01', TICKET_XY_2000, sent=False)                          # 成交单 A
    s3.ev('02', TICKET_XY_3000, sent=False)                          # 同对手第二张、无改口无引用 -> 新成交编号
    s3.ev('03', '2.22 1000 bid', sent=True)                          # 成交单后跟量价 -> 不改成交、不新开成交

    s4 = Conv(tag=tag, label='s4', self_id=spot_self, peer_id='90004', peer_name='平安-赵六', self_name=me, t0=t0)
    s4.ev('01', TICKET_TBD_3000, sent=False)                         # 成交单（机构待定 3000）
    s4.ev('02', TICKET_XY_2000, sent=False, reply_to='01')           # 引用上一张成交单 -> 改量与对手，编号不变
    return {'s1': s1, 's2': s2, 's3': s3, 's4': s4}


def build_money_convs(tag: str, t0: int, money_self: str, spot_self: str, image_file_id: str) -> dict[str, Conv]:
    me = '华夏资金交易员'
    m1 = Conv(tag=tag, label='m1', self_id=money_self, peer_id='70001', peer_name='海通证券', self_name=me, t0=t0)
    m1.ev('01', '出7D 1.58% 单笔5000万起 押利率债', sent=False)               # quote.created
    m1.ev('02', '出7D 1.56% 单笔5000万起 押利率债', sent=False)               # quote.updated（同 QT）
    m1.ev('03', '我方借7D', sent=True, reply_to='01')                          # inquiry.created sourceQuoteId=QT
    m1.ev('04', '这笔借7D做5000万，1.55%可以吗？', sent=True)                 # inquiry.updated
    m1.ev('05', '押券清单看下：\n1105001\n1680102', sent=True)                # collateral.match.created
    m1.ev('06', '1105001可以押95折，1680102待核验', sent=False, reply_to='05')  # collateral.verify.created
    m1.ev('07', '好的，成交', sent=False)                                      # deal.created
    m1.ev('08', '上面这笔本方户用汇盈2号，发海通证券的优得利短债', sent=True)  # deal.updated
    m1.ev('09', '不好意思，这笔7D取消，不做了', sent=True)                     # deal.cancelled

    # 事件级 domain 覆盖：用现券账号 self_id，但事件 domain=money_market
    m2 = Conv(tag=tag, label='m2', self_id=spot_self, peer_id='70002', peer_name='国泰海通', self_name=me, t0=t0,
              domain='money_market')
    m2.ev('01', '国泰海通的君德利A出7D，5000万，1.55%，发汇盈2号，押券1105001可以吗', sent=False)

    # 附件只保留 file_id（huaxia.repo.message），无业务对象的消息同样下发
    m3 = Conv(tag=tag, label='m3', self_id=money_self, peer_id='70003', peer_name='中信证券', self_name=me, t0=t0)
    m3.ev('01', '收到，图见附件', sent=False, extra_segs=[{'type': 'image', 'data': {'file': image_file_id, 'name': 'q.png'}}])
    return {'m1': m1, 'm2': m2, 'm3': m3}


# --------------------------------------------------------------------------------------
# 断言工具
# --------------------------------------------------------------------------------------

QUEBEE_INQ_OUTER = ['fromQQ', 'fromName', 'fromOpenID', 'toQQ', 'toName', 'toOpenID', 'msgID', 'data']
QUEBEE_INQ_DATA = ['quoteID', 'status', 'origSize', 'fqUpdateTime', 'onBehalfOfCompID', 'securityID', 'symbol',
                   'securityType', 'side', 'price', 'priceType', 'yieldType', 'size', 'tradeDate', 'settlDate',
                   'settlType', 'privateQuote', 'quoteDividedFlag', 'bargainFlag', 'ocoFlag', 'exchange', 'whole',
                   'continuation', 'refund', 'refundNum', 'market', 'referenceInfo1', 'eventSource']
QUEBEE_Q_OUTER = ['eventType', 'fromName', 'fromQQ', 'toName', 'toQQ', 'toGroupName', 'toGroupOpenID', 'msgID',
                  'msgId', 'quoteID', 'sendTime', 'status', 'origMsg', 'data']
QUEBEE_Q_DATA = ['quoteID', 'quoteSource', 'securityID', 'symbol', 'side', 'price', 'priceType', 'yieldType', 'size',
                 'bargainFlag', 'quoteDividedFlag', 'ocoFlag', 'privateQuote', 'refund', 'refundNum', 'clearSpeed',
                 'settlType', 'settlDate']
QUEBEE_D_DATA = ['secondaryTradeID', 'quoteID', 'execID', 'transactTime', 'securityID', 'symbol', 'side', 'price',
                 'priceType', 'yieldType', 'yield', 'size', 'settlType', 'settlDate', 'tradeDate', 'partyID',
                 'partyName', 'traderID', 'traderName', 'counterPartyID', 'counterPartyName', 'counterTraderID',
                 'counterTraderName', 'trdSubType', 'trdType', 'trdMatchID', 'allocText', 'bridgePaymentFixedRate', 'text']
REPO_OUTER = ['eventId', 'eventType', 'eventTime', 'sendTime', 'sessionId', 'messageId', 'replyToMessageId', 'data']
REPO_DEAL_DATA = ['inquiryId', 'version', 'status', 'direction', 'tenor', 'amountWan', 'ratePct', 'ourProduct',
                  'counterpartyProduct', 'counterpartyInstitution', 'ourTrader', 'counterpartyTrader', 'sourceQuoteId']
REPO_QUOTE_DATA = ['quoteId', 'version', 'status', 'direction', 'tenor', 'amountWan', 'ratePct', 'institution', 'quotedAt']
REPO_MATCH_DATA = ['matchId', 'inquiryId', 'version', 'bonds']
REPO_VERIFY_DATA = ['verifyId', 'matchId', 'inquiryId', 'version', 'bonds']


def missing(obj: dict, keys: list[str]) -> list[str]:
    return [k for k in keys if not isinstance(obj, dict) or k not in obj]


def _num_eq(s: Any, v: float) -> bool:
    try:
        return abs(float(s) - float(v)) < 1e-9
    except (TypeError, ValueError):
        return False


def msg_key(conv: Conv, payload: dict) -> str | None:
    mid = payload.get('msgID') if 'msgID' in payload else payload.get('messageId')
    return conv.key_of(str(mid or ''))


def by_session(items: list[dict], conv: Conv, topic: str) -> list[dict]:
    out = [x for x in items if x['topic'] == topic and x['session_id'] == conv.session_id]
    out.sort(key=lambda x: (x['partition'], x['offset']))
    return out


def check_generic(ck: Checks, items: list[dict], convs: dict[str, Conv], topic_alias: dict[str, str]) -> None:
    """所有 topic 共用：sha 零篡改、header 一致、同会话同分区、offset 顺序 == 消息顺序、sendTime 单调。"""
    by_sid = {c.session_id: c for c in convs.values()}
    for topic in sorted({x['topic'] for x in items}):
        t_items = [x for x in items if x['topic'] == topic]
        g = f'generic:{topic_alias.get(topic, topic)}'
        ck.check(g, 'payload sha256 == header payload_sha256（零篡改）',
                 all(x['value_sha256'] == x['headers'].get('payload_sha256') for x in t_items),
                 [x['mq_id'] for x in t_items if x['value_sha256'] != x['headers'].get('payload_sha256')])
        ck.check(g, 'Kafka record timestamp == header send_time_ms',
                 all(str(x['timestamp_ms']) == str(x['headers'].get('send_time_ms')) for x in t_items))
        dup = {}
        for x in t_items:
            dup[x['mq_id']] = dup.get(x['mq_id'], 0) + 1
        ck.check(g, '同一 mq_message_id 在 Kafka 只出现一次', all(v == 1 for v in dup.values()),
                 {k: v for k, v in dup.items() if v > 1})
        for sid in sorted({x['session_id'] for x in t_items}):
            conv = by_sid.get(sid)
            s_items = sorted([x for x in t_items if x['session_id'] == sid], key=lambda x: (x['partition'], x['offset']))
            parts = {x['partition'] for x in s_items}
            ck.check(g, f'{conv.label if conv else sid}: 同会话落同一分区（partition key）', len(parts) == 1, sorted(parts))
            ck.check(g, f'{conv.label if conv else sid}: key == <domain>::<session>',
                     all(str(x['key']).endswith('::' + sid) for x in s_items))
            if conv is not None:
                seqs = [conv.seq_of(str((x['payload'] or {}).get('msgID') or (x['payload'] or {}).get('messageId') or '')) for x in s_items]
                ok_seq = all(s is not None for s in seqs) and seqs == sorted(seqs)
                ck.check(g, f'{conv.label}: offset 顺序 == 会话消息顺序 (message_seq 不降)', ok_seq, seqs)
            ts = [int(x['timestamp_ms']) for x in s_items]
            ck.check(g, f'{conv.label if conv else sid}: sendTime 随 offset 不降', ts == sorted(ts))


def check_spot(ck: Checks, items: list[dict], convs: dict[str, Conv]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    s1, s2, s3, s4 = convs['s1'], convs['s2'], convs['s3'], convs['s4']
    spot_items = [x for x in items if x['topic'] in SPOT_TOPICS]

    # ---------- schema ----------
    for x in spot_items:
        p = x['payload'] or {}
        d = p.get('data') or {}
        conv = next((c for c in convs.values() if c.session_id == x['session_id']), None)
        key = msg_key(conv, p) if conv else None
        tag = f"{conv.label if conv else '?'}#{key}"
        if x['topic'] == 'quebee.inquiry':
            g = 'quebee.inquiry:schema'
            ck.check(g, f'{tag} 外层字段齐全（图1 + data 包裹）', not missing(p, QUEBEE_INQ_OUTER), missing(p, QUEBEE_INQ_OUTER))
            ck.check(g, f'{tag} data 字段齐全', not missing(d, QUEBEE_INQ_DATA), missing(d, QUEBEE_INQ_DATA))
            ck.check(g, f'{tag} 无 eventType', 'eventType' not in p)
            ck.check(g, f'{tag} quoteID 为 si- 且外层不重复', str(d.get('quoteID', '')).startswith('si-') and 'quoteID' not in p, d.get('quoteID'))
            ck.check(g, f'{tag} fqUpdateTime 为 long 毫秒 == 消息时间',
                     isinstance(d.get('fqUpdateTime'), int) and conv is not None and key is not None
                     and d.get('fqUpdateTime') == conv.msgs[key]['time'] * 1000, d.get('fqUpdateTime'))
            ck.check(g, f'{tag} side∈1-4 / priceType∈1-4 / yieldType 合法 / eventSource',
                     d.get('side') in ('1', '2', '3', '4') and d.get('priceType') in ('1', '2', '3', '4')
                     and (d.get('priceType') != '3' or d.get('yieldType') in ('MATURITY', 'EXERCISE'))
                     and d.get('eventSource') == 'std_dealer_market', {k: d.get(k) for k in ('side', 'priceType', 'yieldType', 'eventSource')})
            str_keys = [k for k in QUEBEE_INQ_DATA if k != 'fqUpdateTime']
            ck.check(g, f'{tag} 除 fqUpdateTime/tradedSize 外 data 均为 string',
                     all(isinstance(d.get(k), str) for k in str_keys if k in d), [k for k in str_keys if k in d and not isinstance(d.get(k), str)])
            if 'tradedSize' in d:
                ck.check(g, f'{tag} tradedSize 为 Double', isinstance(d['tradedSize'], float), d['tradedSize'])
            extra = sorted(set(p) - set(QUEBEE_INQ_OUTER))
            if extra:
                ck.note(g, f'{tag} 外层多出文档未列字段', extra)
        elif x['topic'] == 'quebee.quote_new':
            g = 'quebee.quote_new:schema'
            ck.check(g, f'{tag} 外层字段齐全', not missing(p, QUEBEE_Q_OUTER), missing(p, QUEBEE_Q_OUTER))
            ck.check(g, f'{tag} data 字段齐全', not missing(d, QUEBEE_Q_DATA), missing(d, QUEBEE_Q_DATA))
            ck.check(g, f'{tag} eventType=quote_new, quoteSource=nlp, quoteID(sq-) 内外一致',
                     p.get('eventType') == 'quote_new' and d.get('quoteSource') == 'nlp'
                     and str(p.get('quoteID', '')).startswith('sq-') and p.get('quoteID') == d.get('quoteID'),
                     {k: p.get(k) for k in ('eventType', 'quoteID')})
            ck.check(g, f'{tag} sendTime 为 long 毫秒 == 消息时间',
                     isinstance(p.get('sendTime'), int) and conv is not None and key is not None
                     and p['sendTime'] == conv.msgs[key]['time'] * 1000, p.get('sendTime'))
            ck.check(g, f'{tag} msgId = msgID + (10+n)', str(p.get('msgId', '')).startswith(str(p.get('msgID'))), (p.get('msgID'), p.get('msgId')))
        elif x['topic'] == 'quebee.deal_details':
            g = 'quebee.deal_details:schema'
            ck.check(g, f'{tag} 外层字段齐全', not missing(p, QUEBEE_Q_OUTER), missing(p, QUEBEE_Q_OUTER))
            ck.check(g, f'{tag} data 字段齐全', not missing(d, QUEBEE_D_DATA), missing(d, QUEBEE_D_DATA))
            ck.check(g, f'{tag} eventType=deal_details 且 fromName/toName 留空',
                     p.get('eventType') == 'deal_details' and p.get('fromName') == '' and p.get('toName') == '')
            ck.check(g, f'{tag} secondaryTradeID == execID',
                     d.get('secondaryTradeID') and d.get('secondaryTradeID') == d.get('execID'), (d.get('secondaryTradeID'), d.get('execID')))
            ck.check(g, f'{tag} secondaryTradeID 前缀 sd-（文档）', str(d.get('secondaryTradeID', '')).startswith('sd-'), d.get('secondaryTradeID'))
            ck.check(g, f'{tag} transactTime yyyy-MM-dd HH:mm:ss.SSS / tradeDate yyyyMMdd',
                     re.fullmatch(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{3}', str(d.get('transactTime', ''))) is not None
                     and re.fullmatch(r'\d{8}', str(d.get('tradeDate', ''))) is not None, (d.get('transactTime'), d.get('tradeDate')))
            ck.check(g, f'{tag} sendTime == 消息时间', conv is not None and key is not None and p.get('sendTime') == conv.msgs[key]['time'] * 1000)
            ck.check(g, f'{tag} priceType=3 时 yield == price', d.get('priceType') != '3' or d.get('yield') == d.get('price'))

    # ---------- S1：成交锁定 / 改量 / 继续要 ----------
    mids = sorted({str((x['payload'] or {}).get('msgID')) for x in spot_items})
    if any(':' in m for m in mids):
        ck.note('quebee:msgID', 'msgID 取内部编号 <self_id>:private:<peer>:<message_id>（非采集端原 message_id）', mids[:3])
    g = 'spot:S1 成交锁定与改量'
    inq1 = by_session(items, s1, 'quebee.inquiry')
    dl1 = by_session(items, s1, 'quebee.deal_details')
    summary['s1'] = {
        'inquiry': [(msg_key(s1, x['payload']), x['payload']['data'].get('quoteID'), x['payload']['data'].get('price'), x['payload']['data'].get('size'), x['payload']['data'].get('side')) for x in inq1],
        'deal_details': [(msg_key(s1, x['payload']), x['payload']['data'].get('secondaryTradeID'), x['payload']['data'].get('price'), x['payload']['data'].get('size'), x['payload']['data'].get('side'), x['payload']['data'].get('quoteID')) for x in dl1],
    }
    inq_m01 = [x for x in inq1 if msg_key(s1, x['payload']) == '01']
    ck.check(g, '#01 我方 ofr 询价 -> quebee.inquiry 1 条（side=2, 2.01, 2000）',
             len(inq_m01) == 1 and inq_m01[0]['payload']['data']['side'] == '2'
             and _num_eq(inq_m01[0]['payload']['data']['price'], 2.01) and _num_eq(inq_m01[0]['payload']['data']['size'], 2000),
             summary['s1']['inquiry'])
    q1 = inq_m01[0]['payload']['data']['quoteID'] if inq_m01 else None
    d_m02 = [x for x in dl1 if msg_key(s1, x['payload']) == '02']
    ck.check(g, '#02 done -> deal_details 1 条（2.01/2000/side=2，quoteID 挂 si-）',
             len(d_m02) == 1 and _num_eq(d_m02[0]['payload']['data']['price'], 2.01)
             and _num_eq(d_m02[0]['payload']['data']['size'], 2000) and d_m02[0]['payload']['data']['side'] == '2'
             and d_m02[0]['payload']['data']['quoteID'] == q1, summary['s1']['deal_details'])
    d1 = d_m02[0]['payload']['data']['secondaryTradeID'] if d_m02 else None
    d_m03 = [x for x in dl1 if msg_key(s1, x['payload']) == '03']
    ck.check(g, '#03 引用成交「量改为3000」-> deal_details 同一成交编号、量 3000、价格方向不变',
             len(d_m03) == 1 and d_m03[0]['payload']['data']['secondaryTradeID'] == d1
             and _num_eq(d_m03[0]['payload']['data']['size'], 3000) and _num_eq(d_m03[0]['payload']['data']['price'], 2.01)
             and d_m03[0]['payload']['data']['side'] == '2', summary['s1']['deal_details'])
    inq_m04 = [x for x in inq1 if msg_key(s1, x['payload']) == '04']
    ck.check(g, '#04「继续要 95 1000」-> 新询价编号（≠原 si-），1.95/1000',
             len(inq_m04) == 1 and inq_m04[0]['payload']['data']['quoteID'] != q1
             and _num_eq(inq_m04[0]['payload']['data']['price'], 1.95) and _num_eq(inq_m04[0]['payload']['data']['size'], 1000),
             summary['s1']['inquiry'])
    q2 = inq_m04[0]['payload']['data']['quoteID'] if inq_m04 else None
    d_m04 = [x for x in dl1 if msg_key(s1, x['payload']) == '04']
    ck.check(g, '#04 不改原成交（无 deal_details，或原编号量价不变）',
             all(x['payload']['data']['secondaryTradeID'] == d1 and _num_eq(x['payload']['data']['size'], 3000)
                 and _num_eq(x['payload']['data']['price'], 2.01) for x in d_m04), [x['payload']['data'] for x in d_m04])
    d_m05 = [x for x in dl1 if msg_key(s1, x['payload']) == '05']
    new_d = [x for x in d_m05 if x['payload']['data']['secondaryTradeID'] != d1]
    ck.check(g, '#05 再 done -> 新成交编号 D2（1.95/1000，quoteID 挂新 si-）',
             len(new_d) == 1 and _num_eq(new_d[0]['payload']['data']['price'], 1.95)
             and _num_eq(new_d[0]['payload']['data']['size'], 1000) and new_d[0]['payload']['data']['quoteID'] == q2,
             summary['s1']['deal_details'])
    ck.check(g, '#05 原成交 D1 不被改写', all(_num_eq(x['payload']['data']['size'], 3000) and _num_eq(x['payload']['data']['price'], 2.01)
                                              for x in d_m05 if x['payload']['data']['secondaryTradeID'] == d1))
    d_m06 = [x for x in dl1 if msg_key(s1, x['payload']) == '06']
    ck.check(g, '#06 成交后裸「2.01 3000」无改口无引用 -> 不产生 deal_details', len(d_m06) == 0, [x['payload']['data'] for x in d_m06])
    ids = {x['payload']['data']['secondaryTradeID'] for x in dl1}
    ck.check(g, 'S1 共 2 个成交编号（D1, D2）', len(ids) == 2, sorted(ids))
    ck.check(g, 'S1 deal_details 条数 == 3（#02, #03, #05）', len(dl1) == 3, len(dl1))

    # ---------- S2：quote_new ----------
    g = 'spot:S2 批量行情'
    q2s = by_session(items, s2, 'quebee.quote_new')
    summary['s2'] = {'quote_new': [(msg_key(s2, x['payload']), x['payload'].get('msgId'), x['payload'].get('quoteID'), x['payload']['data'].get('price'), x['payload']['data'].get('size'), x['payload']['data'].get('side')) for x in q2s],
                     'inquiry': [(msg_key(s2, x['payload']), x['payload']['data'].get('quoteID'), x['payload']['data'].get('price'), x['payload']['data'].get('side')) for x in by_session(items, s2, 'quebee.inquiry')]}
    q2_m02 = [x for x in q2s if msg_key(s2, x['payload']) == '02']
    ck.check(g, '#02 双边行情 -> quote_new 2 条', len(q2_m02) == 2, summary['s2'])
    ck.check(g, '#02 两条 side 都是我方方向 1（bid），不随买卖盘改变', all(x['payload']['data']['side'] == '1' for x in q2_m02))
    ck.check(g, '#02 价格分别 2.05 / 2.03，量 5000/5000',
             sorted(float(x['payload']['data']['price']) for x in q2_m02) == [2.03, 2.05]
             and all(_num_eq(x['payload']['data']['size'], 5000) for x in q2_m02))
    ck.check(g, '#02 msgId 后缀 10、11 依次', [x['payload']['msgId'][-2:] for x in q2_m02] == ['10', '11'],
             [x['payload'].get('msgId') for x in q2_m02])
    ck.check(g, '#02 两条 quoteID 不同', len({x['payload']['quoteID'] for x in q2_m02}) == len(q2_m02))
    inq2 = by_session(items, s2, 'quebee.inquiry')
    ck.check(g, '#01 我方 bid 询价 -> quebee.inquiry（side=1）', any(msg_key(s2, x['payload']) == '01' and x['payload']['data']['side'] == '1' for x in inq2),
             summary['s2']['inquiry'])
    re_emit = [x for x in inq2 if msg_key(s2, x['payload']) == '02']
    if re_emit:
        a = next((x for x in inq2 if msg_key(s2, x['payload']) == '01'), None)
        same = a is not None and all({k: v for k, v in x['payload']['data'].items() if k != 'fqUpdateTime'} == {k: v for k, v in a['payload']['data'].items() if k != 'fqUpdateTime'} for x in re_emit)
        ck.note(g, '#02 对手行情消息又重发了同一 si- 询价（业务字段未变）' if same else '#02 重发了 si- 询价（字段有变化）',
                [x['payload']['data'].get('quoteID') for x in re_emit])

    # ---------- S3：两张成交单同对手无引用 -> 两笔 ----------
    g = 'spot:S3 两张标准化成交单'
    dl3 = by_session(items, s3, 'quebee.deal_details')
    summary['s3'] = [(msg_key(s3, x['payload']), x['payload']['data'].get('secondaryTradeID'), x['payload']['data'].get('price'), x['payload']['data'].get('size'), x['payload']['data'].get('yieldType'), x['payload']['data'].get('counterPartyName')) for x in dl3]
    ids3 = [x['payload']['data']['secondaryTradeID'] for x in dl3]
    ck.check(g, '同对手第二张成交单无改口无引用 -> 2 个成交编号', len(set(ids3)) == 2, summary['s3'])
    first_vals = [x['payload']['data']['size'] for x in dl3 if x['payload']['data']['secondaryTradeID'] == (ids3[0] if ids3 else None)]
    ck.check(g, '前一张量仍是 2000（不被并单）', bool(first_vals) and all(_num_eq(v, 2000) for v in first_vals), first_vals)
    ck.check(g, '第二张 3000、价格均 2.23、yieldType=EXERCISE（正文含行权）',
             any(_num_eq(x['payload']['data']['size'], 3000) for x in dl3)
             and all(_num_eq(x['payload']['data']['price'], 2.23) and x['payload']['data']['yieldType'] == 'EXERCISE' for x in dl3))
    ck.check(g, '#03「2.22 1000 bid」不产生 deal_details', not any(msg_key(s3, x['payload']) == '03' for x in dl3))

    # ---------- S4：引用前一张成交单 -> 改量/对手，编号不变 ----------
    g = 'spot:S4 引用改成交'
    dl4 = by_session(items, s4, 'quebee.deal_details')
    summary['s4'] = [(msg_key(s4, x['payload']), x['payload']['data'].get('secondaryTradeID'), x['payload']['data'].get('price'), x['payload']['data'].get('size'), x['payload']['data'].get('counterPartyName')) for x in dl4]
    ck.check(g, '始终 1 个成交编号', len({x['payload']['data']['secondaryTradeID'] for x in dl4}) == 1 and len(dl4) >= 2, summary['s4'])
    last4 = dl4[-1]['payload']['data'] if dl4 else {}
    ck.check(g, '最终量 2000、价格仍 2.23', _num_eq(last4.get('size'), 2000) and _num_eq(last4.get('price'), 2.23), last4.get('size'))
    return summary


def check_repo(ck: Checks, items: list[dict], convs: dict[str, Conv], deal_topic: str = 'huaxia.repo.deal') -> dict[str, Any]:
    summary: dict[str, Any] = {}
    m1, m2, m3 = convs['m1'], convs['m2'], convs['m3']
    repo_items = [x for x in items if x['topic'] in REPO_TOPICS or x['topic'] == deal_topic]
    ev_ids = [x['payload'].get('eventId') for x in repo_items if isinstance(x['payload'], dict)]
    ck.check('repo:envelope', 'eventId 全局唯一', len(ev_ids) == len(set(ev_ids)), len(ev_ids) - len(set(ev_ids)))
    ck.check('repo:envelope', 'eventId 格式 mq-{yyyyMMdd}-{6位短哈希}-{seq:04d}-{digest6}',
             all(EVENT_ID_RE.match(str(e or '')) for e in ev_ids), [e for e in ev_ids if not EVENT_ID_RE.match(str(e or ''))][:5])
    # 业务编号：新格式、跨会话不相交、同一编号 version 从 1 起连续 +1
    id_sessions: dict[str, set] = {}
    versions: dict[tuple[str, str], list] = {}
    primary = {deal_topic: 'inquiryId', 'huaxia.repo.quote': 'quoteId', 'huaxia.repo.collateral.match': 'matchId',
               'huaxia.repo.collateral.verify': 'verifyId'}
    for x in sorted(repo_items, key=lambda r: (r['partition'], r['offset'])):
        d = (x['payload'] or {}).get('data') or {}
        for k in ('quoteId', 'inquiryId', 'dealId', 'matchId', 'verifyId'):
            if d.get(k):
                id_sessions.setdefault(str(d[k]), set()).add(x['session_id'])
        pk = primary.get(x['topic'])
        if pk and d.get(pk):
            versions.setdefault((x['topic'], str(d[pk])), []).append(d.get('version'))
    bad_fmt = sorted(i for i in id_sessions if not REPO_ID_RE.match(i))
    ck.check('repo:ids', '业务编号格式 {PREFIX}-{yyyyMMdd}-{6位短哈希}-{seq:04d}', bool(id_sessions) and not bad_fmt, bad_fmt[:10])
    shared = {i: sorted(s) for i, s in id_sessions.items() if len(s) > 1}
    ck.check('repo:ids', '业务编号跨会话不相交', not shared, shared)
    bad_ver = {f'{t}:{i}': v for (t, i), v in versions.items() if v != list(range(1, len(v) + 1))}
    ck.check('repo:ids', 'data.version 同一编号从 1 起逐条 +1（deal/quote/match/verify）', bool(versions) and not bad_ver, bad_ver)
    summary['versions'] = {f'{t}:{i}': v for (t, i), v in versions.items()}
    for x in repo_items:
        p = x['payload'] or {}
        conv = next((c for c in convs.values() if c.session_id == x['session_id']), None)
        key = msg_key(conv, p) if conv else None
        tag = f"{conv.label if conv else '?'}#{key}:{p.get('eventType')}"
        g = f"{x['topic']}:schema"
        ck.check(g, f'{tag} 外层 8 字段齐全', not missing(p, REPO_OUTER), missing(p, REPO_OUTER))
        ck.check(g, f'{tag} sendTime/eventTime 为带时区 ISO-8601',
                 ISO_TZ.match(str(p.get('sendTime', ''))) is not None and ISO_TZ.match(str(p.get('eventTime', ''))) is not None,
                 (p.get('sendTime'), p.get('eventTime')))
        ck.check(g, f'{tag} sessionId == 会话号', p.get('sessionId') == x['session_id'], p.get('sessionId'))
        ck.check(g, f'{tag} messageId == 采集端 message_id（与 huaxia.repo.message 同口径，可直接关联）',
                 conv is not None and key is not None and p.get('messageId') == conv.msgs[key]['mid'], p.get('messageId'))
        if conv is not None and key is not None:
            exp_reply = conv.msgs[conv.msgs[key]['reply_to']]['mid'] if conv.msgs[key].get('reply_to') else ''
            ck.check(g, f'{tag} replyToMessageId（无引用为空串）', p.get('replyToMessageId') == exp_reply, (p.get('replyToMessageId'), exp_reply))
        d = p.get('data') or {}
        if x['topic'] == deal_topic:
            miss = missing(d, REPO_DEAL_DATA)
            ck.check(g, f'{tag} data 文档字段齐全（含 version）', not miss, miss)
            ck.check(g, f'{tag} inquiryId 前缀 INQ-', str(d.get('inquiryId', '')).startswith('INQ-'))
            ck.check(g, f'{tag} dealId 只在成交后出现（DL-）并带 tradeDate',
                     ('dealId' in d) == (str(p.get('eventType', '')).startswith('deal.'))
                     and ('dealId' not in d or (str(d['dealId']).startswith('DL-') and re.fullmatch(r'\d{8}', str(d.get('tradeDate', ''))))),
                     {k: d.get(k) for k in ('dealId', 'tradeDate')})
            ck.check(g, f'{tag} amountWan/ratePct 为 number 或 null（不填 0）',
                     all(d.get(k) is None or (isinstance(d.get(k), (int, float)) and d.get(k) != 0) for k in ('amountWan', 'ratePct')))
            ck.check(g, f'{tag} status∈open/cancelled/confirmed, direction∈借/出', d.get('status') in ('open', 'cancelled', 'confirmed') and d.get('direction') in ('借', '出', ''))
        elif x['topic'] == 'huaxia.repo.quote':
            miss = missing(d, REPO_QUOTE_DATA)
            ck.check(g, f'{tag} data 文档字段齐全（含 version）', not miss, miss)
            ck.check(g, f'{tag} quoteId 前缀 QT-，status∈active/cancelled', str(d.get('quoteId', '')).startswith('QT-') and d.get('status') in ('active', 'cancelled'))
        elif x['topic'] == 'huaxia.repo.collateral.match':
            miss = missing(d, REPO_MATCH_DATA)
            ck.check(g, f'{tag} data 文档字段齐全（含 version）', not miss, miss)
            ck.check(g, f'{tag} matchId CM-，bonds[{{bondCode,bondName,faceAmountWan}}]',
                     str(d.get('matchId', '')).startswith('CM-') and isinstance(d.get('bonds'), list)
                     and all(not missing(b, ['bondCode', 'bondName', 'faceAmountWan']) for b in d.get('bonds') or []))
        elif x['topic'] == 'huaxia.repo.collateral.verify':
            miss = missing(d, REPO_VERIFY_DATA)
            ck.check(g, f'{tag} data 文档字段齐全（含 version）', not miss, miss)
            ck.check(g, f'{tag} verifyId CV-，bonds[eligible bool|null, discount str]',
                     str(d.get('verifyId', '')).startswith('CV-') and all(
                         (b.get('eligible') is None or isinstance(b.get('eligible'), bool)) and isinstance(b.get('discount'), str)
                         for b in d.get('bonds') or []))
        elif x['topic'] == 'huaxia.repo.message':
            ck.check(g, f'{tag} eventType=message.created', p.get('eventType') == 'message.created')
            miss = missing(d, ['post_type', 'message_type', 'self_id', 'message_id', 'message_seq', 'time', 'user_id', 'sender', 'message'])
            ck.check(g, f'{tag} data 采集端字段齐全', not miss, miss)
            if conv is not None and key is not None:
                ck.check(g, f'{tag} data.message_id/message_seq 与采集端一致',
                         d.get('message_id') == conv.msgs[key]['mid'] and d.get('message_seq') == conv.msgs[key]['seq'],
                         (d.get('message_id'), d.get('message_seq')))
            raw_s = json.dumps(d, ensure_ascii=False)
            ck.check(g, f'{tag} 附件只留 file_id，无 base64/url/bytes', 'base64' not in raw_s and 'data_base64' not in raw_s and '"url"' not in raw_s)

    # ---------- M1 全生命周期 ----------
    g = 'repo:M1 生命周期'
    deal_ev = by_session(items, m1, deal_topic)
    quote_ev = by_session(items, m1, 'huaxia.repo.quote')
    cm_ev = by_session(items, m1, 'huaxia.repo.collateral.match')
    cv_ev = by_session(items, m1, 'huaxia.repo.collateral.verify')
    msg_ev = by_session(items, m1, 'huaxia.repo.message')
    summary['m1'] = {
        'quote': [(msg_key(m1, x['payload']), x['payload']['eventType'], x['payload']['data'].get('quoteId'), x['payload']['data'].get('ratePct')) for x in quote_ev],
        'deal': [(msg_key(m1, x['payload']), x['payload']['eventType'], x['payload']['data'].get('inquiryId'), x['payload']['data'].get('dealId'),
                  x['payload']['data'].get('status'), x['payload']['data'].get('amountWan'), x['payload']['data'].get('ratePct'),
                  x['payload']['data'].get('sourceQuoteId'), x['payload']['data'].get('ourProductId'), x['payload']['data'].get('counterpartyProductId')) for x in deal_ev],
        'match': [(msg_key(m1, x['payload']), x['payload']['eventType'], x['payload']['data'].get('matchId'), x['payload']['data'].get('inquiryId'), [b.get('bondCode') for b in x['payload']['data'].get('bonds') or []]) for x in cm_ev],
        'verify': [(msg_key(m1, x['payload']), x['payload']['eventType'], x['payload']['data'].get('verifyId'), x['payload']['data'].get('matchId'), [(b.get('bondCode'), b.get('eligible'), b.get('discount')) for b in x['payload']['data'].get('bonds') or []]) for x in cv_ev],
        'message': [(msg_key(m1, x['payload']), x['payload'].get('replyToMessageId')) for x in msg_ev],
    }
    ck.check(g, 'huaxia.repo.quote: 2 条（created -> updated，同一 QT-，1.58 -> 1.56）',
             [x['payload']['eventType'] for x in quote_ev] == ['quote.created', 'quote.updated']
             and len({x['payload']['data']['quoteId'] for x in quote_ev}) == 1
             and [x['payload']['data']['ratePct'] for x in quote_ev] == [1.58, 1.56], summary['m1']['quote'])
    qt = quote_ev[0]['payload']['data']['quoteId'] if quote_ev else None
    exp_types = ['inquiry.created', 'inquiry.updated', 'deal.created', 'deal.updated', 'deal.cancelled']
    ck.check(g, f'{deal_topic}: 5 条，eventType 依次 {exp_types}', [x['payload']['eventType'] for x in deal_ev] == exp_types, summary['m1']['deal'])
    ck.check(g, 'inquiryId 全程不变', len({x['payload']['data']['inquiryId'] for x in deal_ev}) == 1)
    dl_ids = [x['payload']['data'].get('dealId') for x in deal_ev]
    ck.check(g, 'dealId 成交前缺失、成交后不变', dl_ids[:2] == [None, None] and len(set(dl_ids[2:])) == 1 and dl_ids[2] is not None if len(dl_ids) == 5 else False, dl_ids)
    if len(deal_ev) >= 2:
        d0, d1 = deal_ev[0]['payload'], deal_ev[1]['payload']
        ck.check(g, 'inquiry.created: sourceQuoteId == QT，replyToMessageId 指向 #01（忽略会话前缀，前缀问题见 schema 项），金额/利率 null',
                 d0['data'].get('sourceQuoteId') == qt and str(d0['replyToMessageId']).split(':')[-1] == m1.msgs['01']['mid']
                 and d0['data'].get('amountWan') is None and d0['data'].get('ratePct') is None, d0['data'])
        ck.check(g, 'inquiry.updated: 5000 / 1.55', d1['data'].get('amountWan') == 5000.0 and d1['data'].get('ratePct') == 1.55)
    if len(deal_ev) >= 4:
        d3 = deal_ev[3]['payload']['data']
        ck.check(g, 'deal.updated: 产品户模糊匹配主键 PROD800000 / HT_YDL_A', d3.get('ourProductId') == 'PROD800000' and d3.get('counterpartyProductId') == 'HT_YDL_A',
                 {k: d3.get(k) for k in ('ourProduct', 'ourProductId', 'counterpartyProduct', 'counterpartyProductId')})
    if len(deal_ev) >= 5:
        ck.check(g, 'deal.cancelled: status=cancelled', deal_ev[4]['payload']['data'].get('status') == 'cancelled')
    inq_id = deal_ev[0]['payload']['data']['inquiryId'] if deal_ev else None
    ck.check(g, 'collateral.match: 1 条 created，inquiryId 关联，券码 1105001.IB/1680102.IB',
             len(cm_ev) == 1 and cm_ev[0]['payload']['eventType'] == 'collateral.match.created'
             and cm_ev[0]['payload']['data']['inquiryId'] == inq_id
             and [b['bondCode'] for b in cm_ev[0]['payload']['data']['bonds']] == ['1105001.IB', '1680102.IB'], summary['m1']['match'])
    cm_id = cm_ev[0]['payload']['data']['matchId'] if cm_ev else None
    ok_cv = False
    if len(cv_ev) == 1:
        bonds = {b['bondCode']: b for b in cv_ev[0]['payload']['data']['bonds']}
        ok_cv = (cv_ev[0]['payload']['eventType'] == 'collateral.verify.created' and cv_ev[0]['payload']['data']['matchId'] == cm_id
                 and bonds.get('1105001.IB', {}).get('eligible') is True and bonds.get('1105001.IB', {}).get('discount') == '95'
                 and ('1680102.IB' not in bonds or bonds['1680102.IB'].get('eligible') is None))
    ck.check(g, 'collateral.verify: 1 条 created，matchId 关联，1105001 可押 95，1680102 eligible=null', ok_cv, summary['m1']['verify'])
    ck.check(g, 'huaxia.repo.message: 每条消息恰 1 条（9 条），按 message_seq 顺序',
             [msg_key(m1, x['payload']) for x in msg_ev] == [f'{i:02d}' for i in range(1, 10)], summary['m1']['message'])

    # ---------- M2：事件级 domain 覆盖 ----------
    g = 'repo:M2 事件 domain=money_market'
    m2_all = [x for x in items if x['session_id'] == m2.session_id]
    summary['m2'] = [(x['topic'], (x['payload'] or {}).get('eventType')) for x in m2_all]
    ck.check(g, '现券账号 + 事件 domain=money_market -> 只进 huaxia.repo.*，不进 quebee.*',
             bool(m2_all) and all(x['topic'] in REPO_TOPICS or x['topic'] == deal_topic for x in m2_all), summary['m2'])
    ck.check(g, '产生 repo.message 1 条 + 询价/对券', sum(1 for x in m2_all if x['topic'] == 'huaxia.repo.message') == 1
             and any(x['topic'] == deal_topic for x in m2_all) and any(x['topic'] == 'huaxia.repo.collateral.match' for x in m2_all), summary['m2'])

    # ---------- M3：附件 ----------
    g = 'repo:M3 附件消息'
    m3_msg = by_session(items, m3, 'huaxia.repo.message')
    segs = (m3_msg[0]['payload']['data'].get('message') if m3_msg else None) or []
    img = [s for s in segs if s.get('type') == 'image']
    ck.check(g, 'repo.message 1 条，image 段只含 file_id', len(m3_msg) == 1 and len(img) == 1 and list(img[0]['data'].keys()) == ['file_id'], segs)
    summary['m3'] = segs
    return summary


# --------------------------------------------------------------------------------------
# 阶段实现
# --------------------------------------------------------------------------------------


def base_env(data_dir: Path, *, kafka: str, api_key: str, public_only: str, extra: dict[str, str] | None = None) -> dict[str, str]:
    env = {
        'MSG_RECEIVER_PUBLIC_ONLY': public_only,
        'MSG_RECEIVER_API_KEY': api_key,
        'MSG_RECEIVER_DATA_DIR': str(data_dir),
        'DB_BACKEND': 'sqlite',
        'SQLITE_DB_PATH': str(data_dir / 'huaxia_parse.sqlite3'),
        'KAFKA_BOOTSTRAP_SERVERS': kafka,
        'IM_REORDER_WINDOW_MS': '300',
        'IM_DEFAULT_DOMAIN': 'spot_bond',
        'LLM_ENABLED': '0',
        'ENGINE_MODE': 'auto',
        'SPOT_VISION': 'off',
        'PARSE_WORKERS': '4',
        'REPO_DEAL_CONDITION_RULE': 'oral_required',
        'MQ_OUTBOX_RETRY_BASE_MS': '500',
        'MSG_RECEIVER_MEDIA_DIR': str(data_dir / 'media'),
    }
    env.update(extra or {})
    return env


def png_bytes(tag: str) -> bytes:
    # 最小 PNG 头 + 唯一尾巴（只做转存，不送视觉）
    return b'\x89PNG\r\n\x1a\n' + b'\x00\x00\x00\rIHDR' + hashlib.sha256(tag.encode()).digest()


def phase_a(args, ck: Checks, tag: str, out_dir: Path) -> dict[str, Any]:
    data_dir = Path(args.work_root) / f'{tag}-A'
    api_key = secrets.token_hex(16)
    post_secret = secrets.token_hex(16)
    col_secret = secrets.token_hex(16)
    spot_self = f'hxs{tag}'
    money_self = f'hxm{tag}'
    collector = f'im:{spot_self}'
    kafka = '' if args.dry_run else args.bootstrap
    env = base_env(data_dir, kafka=kafka, api_key=api_key, public_only='1', extra={
        'MSG_RECEIVER_POST_SECRET': post_secret,
        'COLLECTOR_POST_SECRETS_JSON': json.dumps({collector: col_secret}),
        'QIDIAN_ACCOUNT_DOMAINS_JSON': json.dumps({money_self: 'money_market'}),
    })
    rcv = Receiver('A', data_dir, args.port, env)
    tap = None if args.dry_run else KafkaTap(args.bootstrap, ALL_TOPICS, tag)
    if tap is not None:
        tap.pump(3.0)  # 先读完历史
    rcv.start()
    res: dict[str, Any] = {'data_dir': str(data_dir)}
    convs: dict[str, Conv] = {}
    try:
        base = rcv.base
        auth = {'Authorization': f'Bearer {api_key}'}
        g = 'receiver:public-api'
        # ---- 文件上传（sha/size 校验）----
        img = png_bytes(tag)
        sha = hashlib.sha256(img).hexdigest()
        code, lh, obj, _ = http('POST', base + f'/v1/files?name=q.png&type=image&sha256={sha}&size={len(img)}', img,
                                {**auth, 'Content-Type': 'image/png', 'X-Request-ID': f'e2e-{tag}-file'})
        ck.check(g, 'POST /v1/files 200 且 file_id == sha256', code == 200 and isinstance(obj, dict) and obj.get('file_id') == sha, (code, obj))
        ck.check(g, '/v1/files 响应带上游 X-Request-ID', lh.get('x-request-id') == f'e2e-{tag}-file', lh.get('x-request-id'))
        code, _, obj, _ = http('POST', base + f'/v1/files?name=q.png&type=image&sha256={"0" * 64}', img, {**auth, 'Content-Type': 'image/png'})
        ck.check(g, '/v1/files sha256 不符 -> 422 FILE_SHA256_MISMATCH 原子退回', code == 422 and (obj or {}).get('error') == 'FILE_SHA256_MISMATCH', (code, obj))

        spot = build_spot_convs(tag, int(time.time()) - 3600, spot_self)
        money = build_money_convs(tag, int(time.time()) - 1800, money_self, spot_self, sha)
        convs = {**spot, **money}
        res['sessions'] = {k: c.session_id for k, c in convs.items()}

        # ---- 发送：轮换鉴权方式（Bearer / X-API-Key / X-Huaxia-Signature 任意时间戳 / go-cqhttp X-Signature）----
        modes = ['bearer', 'x-api-key', 'huaxia-sig', 'x-signature']
        sig_ts = ['1', '946684800', '4102444800', '99999999999']
        acks: list[dict] = []
        n = 0
        for label in ('s1', 's2', 's3', 's4', 'm1', 'm2', 'm3'):
            conv = convs[label]
            for key, ev in conv.events:
                mode = modes[n % len(modes)]
                # 资金账号不在 collector 签名白名单内：签名模式只用于现券账号
                if mode == 'huaxia-sig' and ev['self_id'] != spot_self:
                    mode = 'bearer'
                rid = f'e2e-{tag}-{label}-{key}'
                code, lh, obj = post_event(base, ev, api_key=api_key, mode=mode, secret=col_secret, collector=collector,
                                           ts=sig_ts[n % len(sig_ts)], rid=rid, post_secret=post_secret)
                acks.append({'label': label, 'key': key, 'mode': mode, 'code': code, 'rid_echo': lh.get('x-request-id') == rid,
                             'status': (obj or {}).get('status') if isinstance(obj, dict) else None,
                             'domain': (obj or {}).get('domain') if isinstance(obj, dict) else None,
                             'raw_message_emitted': (obj or {}).get('raw_message_emitted') if isinstance(obj, dict) else None,
                             'error': (obj or {}).get('error') if isinstance(obj, dict) else obj})
                n += 1
        res['acks'] = acks
        ck.check(g, f'POST /v1/messages 全部 200 queued（{len(acks)} 条，含 4 种鉴权）',
                 all(a['code'] == 200 and a['status'] == 'queued' for a in acks), [a for a in acks if a['code'] != 200 or a['status'] != 'queued'])
        ck.check(g, 'X-Huaxia-Signature 时间戳任意偏差（1 / 2000 / 2100 / 5138 年）均通过',
                 all(a['code'] == 200 for a in acks if a['mode'] == 'huaxia-sig') and any(a['mode'] == 'huaxia-sig' for a in acks))
        ck.check(g, '每个响应回显上游 X-Request-ID', all(a['rid_echo'] for a in acks))
        ck.check(g, '资金账号与事件 domain 正确分域',
                 all(a['domain'] == ('money_market' if a['label'].startswith('m') else 'spot_bond') for a in acks), [(a['label'], a['domain']) for a in acks])
        ck.check(g, '资金消息回执 raw_message_emitted=true（收下即写 huaxia.repo.message）',
                 all(a['raw_message_emitted'] for a in acks if a['label'].startswith('m')))

        # ---- 幂等 / 冲突 ----
        k0, ev0 = money['m1'].events[0]
        code, _, obj = post_event(base, ev0, api_key=api_key)
        ck.check(g, '重复同一事件 -> 200 duplicate=true', code == 200 and (obj or {}).get('duplicate') is True, (code, obj))
        ev_conf = json.loads(json.dumps(ev0))
        ev_conf['message'] = [{'type': 'text', 'data': {'text': '改过的内容'}}]
        code, _, obj = post_event(base, ev_conf, api_key=api_key)
        ck.check(g, '同 message_id 内容不同 -> 409 MESSAGE_ID_CONTENT_CONFLICT', code == 409 and (obj or {}).get('error') == 'MESSAGE_ID_CONTENT_CONFLICT', (code, obj))
        code, lh, obj = post_event(base, ev0, api_key=api_key, mode='huaxia-sig', secret='wrong-secret', collector=collector, ts='1', rid=f'e2e-{tag}-badsig')
        ck.check(g, '错误 X-Huaxia-Signature -> 401 且仍带 X-Request-ID', code == 401 and lh.get('x-request-id') == f'e2e-{tag}-badsig', (code, obj))
        code, _, obj = post_event(base, {'post_type': 'meta_event', 'meta_event_type': 'heartbeat', 'self_id': money_self, 'time': int(time.time())}, api_key=api_key)
        ck.check(g, 'meta_event 心跳 -> 200 ignored（不入 Kafka）', code == 200 and (obj or {}).get('ignored') is True, (code, obj))

        # ---- X-Request-ID 生成 / 替换 / 单值 / 非 200 路径 ----
        g = 'receiver:request-id'
        code, lh, _, rh = http('POST', base + '/v1/messages', {'post_type': 'meta_event'}, auth)
        ck.check(g, '无上游请求号时生成 32 位 hex', HEX32.match(lh.get('x-request-id') or '') is not None, lh.get('x-request-id'))
        ck.check(g, '响应只有一个 X-Request-ID 头', len(rh.get_all('X-Request-ID') or []) == 1)
        for bad in ('a b', 'x' * 129, '<script>', 'id;rm'):
            _, lh, _, _ = http('POST', base + '/v1/messages', {'post_type': 'meta_event'}, {**auth, 'X-Request-ID': bad})
            ck.check(g, f'不安全请求号被替换: {bad[:12]!r}', HEX32.match(lh.get('x-request-id') or '') is not None)
        code, lh, obj, _ = http('GET', base + '/healthz', None, {'X-Request-ID': f'e2e-{tag}-404'})
        ck.check(g, 'PUBLIC_ONLY=1 时 GET /healthz -> 404 NOT_FOUND 带请求号', code == 404 and lh.get('x-request-id') == f'e2e-{tag}-404', (code, obj))
        code, lh, obj, _ = http('POST', base + '/v1/mq/drain', {}, {**auth, 'X-Request-ID': f'e2e-{tag}-404b'})
        ck.check(g, 'PUBLIC_ONLY=1 时内部路由 POST /v1/mq/drain -> 404', code == 404 and lh.get('x-request-id') == f'e2e-{tag}-404b', (code, obj))
        code, lh, _, _ = http('OPTIONS', base + '/v1/files', None, {'X-Request-ID': f'e2e-{tag}-opt'})
        ck.check(g, 'OPTIONS -> 204 带请求号', code == 204 and lh.get('x-request-id') == f'e2e-{tag}-opt', code)
        code, lh, obj, _ = http('POST', base + '/v1/messages', b'{not json', {**auth, 'Content-Type': 'application/json', 'X-Request-ID': f'e2e-{tag}-400'})
        ck.check(g, '非法 JSON -> 400 INVALID_JSON 带请求号', code == 400 and lh.get('x-request-id') == f'e2e-{tag}-400', (code, obj))
        for meth in ('PUT', 'PATCH'):
            rid_m = f'e2e-{tag}-{meth.lower()}'
            code, lh, obj, _ = http(meth, base + '/v1/messages', b'{}', {**auth, 'Content-Type': 'application/json', 'X-Request-ID': rid_m})
            ck.check(g, f'未实现方法 {meth} -> 405 JSON {{error:METHOD_NOT_ALLOWED, retryable:false, request_id}} 且带 X-Request-ID',
                     code == 405 and obj == {'error': 'METHOD_NOT_ALLOWED', 'retryable': False, 'request_id': rid_m}
                     and lh.get('x-request-id') == rid_m and str(lh.get('content-type', '')).startswith('application/json'),
                     {'code': code, 'x-request-id': lh.get('x-request-id'), 'content-type': lh.get('content-type'), 'body': str(obj)[:120]})
            if code == 405 and 'allow' not in lh:
                ck.note(g, f'{meth} 405 响应无 Allow 头（RFC 9110 §15.5.6 要求 MUST）', sorted(lh))

        # ---- 500：对外接口不回显异常原文 ----
        g = 'receiver:500-masking'
        boom = b'\x89PNG\r\n\x1a\n' + b'BOOM' + tag.encode()
        boom_sha = hashlib.sha256(boom).hexdigest()
        blocker = Path(env['MSG_RECEIVER_MEDIA_DIR']) / boom_sha[:2]
        blocker.parent.mkdir(parents=True, exist_ok=True)
        blocker.write_bytes(b'not-a-directory')  # 让 mkdir(<media>/<sha前2位>) 失败 -> 未预期 OSError
        rid500 = f'e2e-{tag}-500'
        code, lh, obj, _ = http('POST', base + '/v1/files?name=b.png&type=image', boom, {**auth, 'Content-Type': 'image/png', 'X-Request-ID': rid500})
        ck.check(g, '/v1/files 内部异常 -> 500 {"error":"INTERNAL_ERROR","retryable":true,"request_id":<rid>}',
                 code == 500 and obj == {'error': 'INTERNAL_ERROR', 'retryable': True, 'request_id': rid500}, (code, obj))
        ck.check(g, '500 响应头 X-Request-ID == body.request_id', lh.get('x-request-id') == rid500)
        ck.check(g, '500 响应不含异常原文/路径', isinstance(obj, dict) and all(s not in json.dumps(obj) for s in ('Error', str(data_dir), boom_sha[:2] + '/', 'Traceback')))
        rid500g = f'e2e-{tag}-500gen'
        code, lh, obj, _ = http('POST', base + '/v1/files?name=b.png&type=image', boom, {**auth, 'Content-Type': 'image/png'})
        ck.check(g, '无上游请求号的 500：request_id 为生成的 32 hex 且与响应头一致',
                 code == 500 and isinstance(obj, dict) and HEX32.match(str(obj.get('request_id'))) is not None and lh.get('x-request-id') == obj.get('request_id'), (code, obj))
        res['rid500_generated'] = (obj or {}).get('request_id') if isinstance(obj, dict) else None
        del rid500g

        # ---- 等待解析与投递 ----
        if tap is not None:
            def _enough(recs: list[dict]) -> bool:
                sids = {c.session_id for c in convs.values()}
                got = {r['session_id'] for r in recs}
                n_msg = sum(1 for r in recs if r['topic'] == 'huaxia.repo.message')
                return sids <= got and n_msg >= 11
            tap.wait_until(_enough, timeout_s=args.wait, idle_s=6.0)
            items = list(tap.records)
        else:
            time.sleep(min(args.wait, 25))
            items = []
        db_path = data_dir / 'huaxia_parse.sqlite3'
        rows = outbox_rows(db_path, tag)
        if args.dry_run:
            items = rows_as_items(rows)
        (out_dir / 'phaseA_items.jsonl').write_text('\n'.join(json.dumps(x, ensure_ascii=False) for x in items), encoding='utf-8')
        (out_dir / 'phaseA_outbox.json').write_text(json.dumps([{k: v for k, v in r.items() if k != 'payload_json'} for r in rows], ensure_ascii=False, indent=1), encoding='utf-8')

        # ---- per-topic 统计 ----
        per_topic = {t: sum(1 for x in items if x['topic'] == t) for t in ALL_TOPICS}
        res['per_topic_counts'] = per_topic
        print('per-topic counts:', json.dumps(per_topic, ensure_ascii=False), flush=True)
        for t in ALL_TOPICS:
            ck.check(f'arrival:{t}', '本次运行在该 topic 收到消息', per_topic[t] > 0, per_topic[t])

        check_generic(ck, items, convs, {})
        res['spot'] = check_spot(ck, items, convs)
        res['repo'] = check_repo(ck, items, convs)

        # ---- outbox 与 Kafka 一一对应（publish-before-persist 正常路径）----
        g = 'outbox:phaseA'
        live = [r for r in rows if r['route'] != 'staging']
        staged = [r for r in rows if r['route'] == 'staging']
        res['outbox_status'] = {}
        for r in rows:
            k = f"{r['topic']}:{r['status']}"
            res['outbox_status'][k] = res['outbox_status'].get(k, 0) + 1
        if not args.dry_run:
            ck.check(g, '所有非暂存 outbox 行 status=published, attempts=1, 有 partition/offset',
                     bool(live) and all(r['status'] == 'published' and r['attempts'] == 1 and r['kafka_offset'] is not None for r in live),
                     [(r['topic'], r['status'], r['attempts'], r['last_error']) for r in live if r['status'] != 'published' or r['attempts'] != 1][:10])
            by_coord = {(x['topic'], x['partition'], x['offset']): x for x in items}
            mism = []
            for r in live:
                x = by_coord.get((r['topic'], r['kafka_partition'], r['kafka_offset']))
                if x is None or x['mq_id'] != r['mq_message_id'] or x['value_sha256'] != r['payload_sha256']:
                    mism.append((r['topic'], r['mq_message_id'], r['kafka_partition'], r['kafka_offset']))
            ck.check(g, 'outbox 记录的 (topic, partition, offset) 指向的 Kafka 记录 = 同一 mq_message_id 且 sha256 相同', not mism, mism[:10])
            ck.check(g, 'Kafka 条数 == outbox 非暂存行数（不多不少）', len(items) == len(live), (len(items), len(live)))
            kafka_ids = {x['mq_id'] for x in items}
            ck.check(g, '每条 Kafka 记录都能在 outbox 找到', kafka_ids <= {r['mq_message_id'] for r in live}, sorted(kafka_ids - {r['mq_message_id'] for r in live})[:10])
        ck.check(g, 'route=staging（huaxia.parse.*）只落库不外发：kafka_offset 为空、status=staged',
                 all(r['topic'] in STAGING_TOPICS and r['status'] == 'staged' and r['kafka_offset'] is None for r in staged) and bool(staged),
                 (len(staged), sorted({r['topic'] for r in staged})))
        ck.check(g, '每轮解析产生 1 条 mq-staging-1.0 暂存（现券 bond / 资金 repo）',
                 {r['topic'] for r in staged} == set(STAGING_TOPICS), sorted({r['topic'] for r in staged}))

        # ---- [ACCESS] 日志 ----
        time.sleep(1.0)
        logs = rcv.read_logs()
        g = 'receiver:access-log'
        acc = []
        for line in rcv.main_log().splitlines():
            if '[ACCESS] ' in line:
                try:
                    acc.append(json.loads(line.split('[ACCESS] ', 1)[1]))
                except Exception:  # noqa: BLE001
                    pass
        acc_rids = {a.get('request_id') for a in acc}
        want = [f'e2e-{tag}-{a["label"]}-{a["key"]}' for a in acks] + [f'e2e-{tag}-file', rid500, f'e2e-{tag}-badsig']
        ck.check(g, '[ACCESS] 行含每个请求的 request_id', all(w in acc_rids for w in want), [w for w in want if w not in acc_rids][:10])
        ck.check(g, '[ACCESS] 记录不含 Authorization 字段', all('authorization' not in {k.lower() for k in a} for a in acc))
        leaks = [nm for nm, s in (('api_key', api_key), ('post_secret', post_secret), ('collector_secret', col_secret)) if s in logs]
        ck.check(g, '所有日志不含 API key / 签名密钥', not leaks, leaks)
        ck.check(g, '日志不含 "Bearer "', 'Bearer ' not in logs)
        a500 = [a for a in acc if a.get('request_id') == rid500]
        ck.check(g, '500 请求的 [ACCESS] status=500', bool(a500) and a500[0].get('status') == 500, a500)
        ck.check(g, '错误日志带 request_id 并保留异常详情（只在服务端）', f'request_id={rid500}' in logs and ('FileExistsError' in logs or 'NotADirectoryError' in logs or 'OSError' in logs))
        a_put = [a for a in acc if a.get('request_id') in (f'e2e-{tag}-put', f'e2e-{tag}-patch')]
        ck.check(g, 'PUT/PATCH 405 的 [ACCESS] 记录 request_id 与响应一致、status=405',
                 len(a_put) == 2 and all(a.get('status') == 405 for a in a_put), a_put)
        a_files = [a for a in acc if a.get('path') == '/v1/files']
        ck.check(g, '/v1/files 访问日志无查询串', all('?' not in str(a.get('path')) for a in a_files) and 'sha256=' not in json.dumps(a_files))
    finally:
        if tap is not None:
            tap.close()
        rcv.stop()
    res['convs'] = {k: {'session_id': c.session_id, 'msgs': c.msgs} for k, c in convs.items()}
    res['_api_key'] = api_key  # 仅供 B 阶段复用；summary 写盘前删除
    res['_money_self'] = money_self
    res['_spot_self'] = spot_self
    return res


def phase_b(args, ck: Checks, tag: str, out_dir: Path, a_res: dict[str, Any]) -> dict[str, Any]:
    """同库重启 PUBLIC_ONLY=0：内部 /v1/mq 统计 + 并发 drain 竞态探测。"""
    data_dir = Path(a_res['data_dir'])
    api_key = a_res['_api_key']
    money_self = a_res['_money_self']
    env = base_env(data_dir, kafka=args.bootstrap, api_key=api_key, public_only='0', extra={
        'QIDIAN_ACCOUNT_DOMAINS_JSON': json.dumps({money_self: 'money_market'}),
    })
    rcv = Receiver('B', data_dir, args.port + 1, env)
    rcv.start()
    res: dict[str, Any] = {}
    auth = {'Authorization': f'Bearer {api_key}'}
    try:
        g = 'internal:/v1/mq'
        code, _, obj, _ = http('GET', rcv.base + '/v1/mq/messages?limit=500', None, auth)
        stats = (obj or {}).get('stats') or {}
        res['stats'] = stats
        topics = stats.get('topics') or {}
        ck.check(g, 'GET /v1/mq/messages 200，mode=kafka', code == 200 and stats.get('mode') == 'kafka', (code, stats.get('mode')))
        exp_topics = {'spot_inquiry': 'quebee.inquiry', 'spot_quote': 'quebee.quote_new', 'spot_deal': 'quebee.deal_details',
                      'repo_deal': 'huaxia.repo.deal', 'repo_quote': 'huaxia.repo.quote', 'repo_collateral_match': 'huaxia.repo.collateral.match',
                      'repo_collateral_verify': 'huaxia.repo.collateral.verify', 'repo_message': 'huaxia.repo.message'}
        ck.check(g, 'stats.topics == 8 个文档 topic', topics == exp_topics, topics)
        msgs = [m for m in (obj or {}).get('messages') or [] if tag in str(m.get('session_id'))]
        ck.check(g, '/v1/mq/messages 默认不含 staging', all(m.get('route') != 'staging' for m in msgs) and bool(msgs), len(msgs))
        st_ms = [int(m.get('send_time_ms') or 0) for m in msgs]
        ck.check(g, '/v1/mq/messages 按 sendTime 升序', st_ms == sorted(st_ms))
        counts = stats.get('counts') or {}
        ck.check(g, 'stats.counts 来自 DB（重启后仍可见），无 retry_pending/dead_letter',
                 any(k.endswith(':published') for k in counts) and not any(k.endswith((':retry_pending', ':dead_letter', ':pending')) for k in counts), counts)
        code, _, obj, _ = http('GET', rcv.base + '/v1/mq/outbox?limit=500', None, auth)
        st_items = [m for m in (obj or {}).get('items') or [] if tag in str(m.get('session_id'))]
        ck.check(g, 'GET /v1/mq/outbox 返回 mq-staging-1.0 暂存（route=staging）',
                 code == 200 and bool(st_items) and all(m.get('route') == 'staging' and (m.get('payload') or {}).get('schema_version') == 'mq-staging-1.0' for m in st_items),
                 (code, len(st_items)))
        code, _, obj, _ = http('POST', rcv.base + '/v1/mq/drain', {'max_items': 500}, auth)
        ck.check(g, 'POST /v1/mq/drain：已 published 不重投（drained=0）', code == 200 and (obj or {}).get('drained') == 0, (code, (obj or {}).get('drained')))

        # ---- 并发 drain 竞态探测：claim_due_mq_outbox_records 也会领 pending（发送中）行 ----
        if args.race:
            g = 'outbox:drain-race'
            tap = KafkaTap(args.bootstrap, ALL_TOPICS, tag + 'r')
            tap.pump(2.0)
            stop = threading.Event()
            drains = {'n': 0, 'drained': 0}

            def _hammer() -> None:
                while not stop.is_set():
                    try:
                        c, _, o, _ = http('POST', rcv.base + '/v1/mq/drain', {'max_items': 500}, auth, timeout=10)
                        drains['n'] += 1
                        drains['drained'] += int((o or {}).get('drained') or 0) if c == 200 else 0
                    except Exception:  # noqa: BLE001
                        pass
            ths = [threading.Thread(target=_hammer, daemon=True) for _ in range(3)]
            for t in ths:
                t.start()
            rc = Conv(tag=tag + 'r', label='race', self_id=f'hxm{tag}r', peer_id='71000', peer_name='海通证券', self_name='华夏资金交易员',
                      t0=int(time.time()) - 600, domain='money_market')
            texts = ['出7D 1.58% 单笔5000万起', '出14D 1.60%', '我方借7D 3000万 1.55%', '押券清单：\n1105001', '1105001可以押95折']
            for i in range(args.race_n):
                ev = rc.ev(f'{i:03d}', texts[i % len(texts)], sent=(i % 2 == 1))
                post_event(rcv.base, ev, api_key=api_key)
            tap.wait_until(lambda r: sum(1 for x in r if x['topic'] == 'huaxia.repo.message') >= args.race_n, timeout_s=args.wait, idle_s=5.0)
            stop.set()
            for t in ths:
                t.join(timeout=15)
            dup: dict[str, int] = {}
            for x in tap.records:
                dup[x['mq_id']] = dup.get(x['mq_id'], 0) + 1
            dups = {k: v for k, v in dup.items() if v > 1}
            res['race'] = {'drain_calls': drains['n'], 'drained_total': drains['drained'], 'kafka_records': len(tap.records), 'duplicates': dups}
            ck.check(g, f'{args.race_n} 条资金消息 + 3 线程并发 drain：Kafka 无重复 mq_message_id', not dups,
                     res['race'])
            tap.close()
    finally:
        rcv.stop()
    return res


def phase_c(args, ck: Checks, tag: str, out_dir: Path, mode: str = 'auto') -> dict[str, Any]:
    """Kafka 不可达 -> 先落库 retry_pending；恢复后每个 mq_message_id 在 Kafka 上恰好 1 条。

    mode='auto'  ：默认后台自动补投（MQ_OUTBOX_RETRY_INTERVAL_S 默认 5s），恢复后不调 drain，等待自动补投；
    mode='manual'：MQ_OUTBOX_RETRY_INTERVAL_S=0 关闭后台线程，恢复后手工 POST /v1/mq/drain（内部路由）。
    """
    ctag = tag + ('c' if mode == 'auto' else 'cm')
    data_dir = Path(args.work_root) / f'{tag}-C-{mode}'
    api_key = secrets.token_hex(16)
    money_self = f'hxm{ctag}'
    spot_self = f'hxs{ctag}'
    extra = {'QIDIAN_ACCOUNT_DOMAINS_JSON': json.dumps({money_self: 'money_market'})}
    if mode == 'manual':
        extra['MQ_OUTBOX_RETRY_INTERVAL_S'] = '0'
    port0 = args.port + (2 if mode == 'auto' else 5)
    res: dict[str, Any] = {'mode': mode}
    tap = KafkaTap(args.bootstrap, ALL_TOPICS, ctag)
    tap.pump(2.0)
    rcv = Receiver(f'C1-{mode}', data_dir, port0, base_env(data_dir, kafka='127.0.0.1:1', api_key=api_key, public_only='1', extra=extra))
    rcv.start()
    mc = Conv(tag=ctag, label='mc', self_id=money_self, peer_id='72001', peer_name='海通证券', self_name='华夏资金交易员', t0=int(time.time()) - 900)
    mc.ev('01', '出7D 1.58% 单笔5000万起 押利率债', sent=False)
    mc.ev('02', '我方借7D', sent=True, reply_to='01')
    sc = Conv(tag=ctag, label='sc', self_id=spot_self, peer_id='92001', peer_name='国利-张三', self_name='华夏现券交易员', t0=int(time.time()) - 900)
    sc.ev('01', '24国开10 ofr 2.01 2000', sent=True)
    sc.ev('02', 'done', sent=False)
    db_path = data_dir / 'huaxia_parse.sqlite3'
    g = f'publish-before-persist:{mode}'
    try:
        for conv in (mc, sc):
            for _, ev in conv.events:
                code, _, obj = post_event(rcv.base, ev, api_key=api_key)
                ck.check(g, f'Kafka 不可达时 {conv.label} 消息仍 200 queued', code == 200 and (obj or {}).get('status') == 'queued', (code, obj))
        deadline = time.time() + args.wait
        rows: list[dict] = []
        while time.time() < deadline:
            rows = [r for r in outbox_rows(db_path, ctag) if r['route'] != 'staging']
            topics_now = {r['topic'] for r in rows}
            if {'huaxia.repo.message', 'huaxia.repo.quote', 'huaxia.repo.deal', 'quebee.inquiry', 'quebee.deal_details'} <= topics_now:
                time.sleep(3)
                rows = [r for r in outbox_rows(db_path, ctag) if r['route'] != 'staging']
                break
            time.sleep(1)
        res['offline_rows'] = [(r['topic'], r['status'], r['attempts'], (r['last_error'] or '')[:60]) for r in rows]
        ck.check(g, 'Kafka 不可达：业务报文已落 hx_mq_outbox（含 5 个 topic）',
                 {'huaxia.repo.message', 'huaxia.repo.quote', 'huaxia.repo.deal', 'quebee.inquiry', 'quebee.deal_details'} <= {r['topic'] for r in rows},
                 res['offline_rows'])
        ck.check(g, 'Kafka 不可达：outbox 行 status=retry_pending、kafka_offset 为空、payload 已持久化、last_error 记 Kafka 异常',
                 bool(rows) and all(r['status'] == 'retry_pending' and r['kafka_offset'] is None and r['payload_json'] and 'Kafka' in str(r['last_error']) for r in rows),
                 res['offline_rows'])
        raw_counts: dict[str, int] = {}
        for r in rows:
            if r['topic'] == 'huaxia.repo.message':
                raw_counts[r['message_id']] = raw_counts.get(r['message_id'], 0) + 1
        ck.check(g, 'Kafka 不可达：repo.message 每条消息只落一行（去重不被异常污染）', raw_counts and all(v == 1 for v in raw_counts.values()), raw_counts)
        tap.pump(3.0)
        ck.check(g, 'Kafka 不可达期间 Kafka 上没有本批记录', len(tap.records) == 0, len(tap.records))
    finally:
        rcv.stop()

    # 恢复 Kafka：同库重启（PUBLIC_ONLY=0 仅为调用 /v1/mq/drain）
    rcv2 = Receiver(f'C2-{mode}', data_dir, port0 + 1, base_env(data_dir, kafka=args.bootstrap, api_key=api_key, public_only='0', extra=extra))
    rcv2.start()
    auth = {'Authorization': f'Bearer {api_key}'}
    try:
        if mode == 'manual':
            time.sleep(1.5)  # 等过退避期
            tap.pump(2.0)
            ck.check(g, '后台补投关闭时恢复后不会自动发送', len(tap.records) == 0, len(tap.records))
            code, _, obj, _ = http('POST', rcv2.base + '/v1/mq/drain', {'max_items': 500}, auth)
            ck.check(g, '恢复后手工 POST /v1/mq/drain 投递全部积压', code == 200 and (obj or {}).get('drained') == len(rows), (code, (obj or {}).get('drained'), len(rows)))
            tap.wait_until(lambda r: len(r) >= len(rows), timeout_s=30, idle_s=3.0)
        else:
            t_rec = time.time()
            ok_auto = tap.wait_until(lambda r: len(r) >= len(rows), timeout_s=60, idle_s=4.0)
            res['auto_drain_seconds'] = round(time.time() - t_rec, 1)
            ck.check(g, '恢复后不调 drain，后台自动补投全部积压', ok_auto and len(tap.records) >= len(rows),
                     {'kafka': len(tap.records), 'outbox': len(rows), 'seconds': res['auto_drain_seconds']})
        after = [r for r in outbox_rows(db_path, ctag) if r['route'] != 'staging']
        ck.check(g, '恢复后 outbox 全部 published 且有 offset', all(r['status'] == 'published' and r['kafka_offset'] is not None for r in after),
                 [(r['topic'], r['status']) for r in after if r['status'] != 'published'])
        dup: dict[str, int] = {}
        for x in tap.records:
            dup[x['mq_id']] = dup.get(x['mq_id'], 0) + 1
        ck.check(g, 'Kafka 上每个 mq_message_id 恰好 1 条', set(dup) == {r['mq_message_id'] for r in after} and all(v == 1 for v in dup.values()),
                 {'kafka': len(tap.records), 'outbox': len(after), 'dups': {k: v for k, v in dup.items() if v > 1}})
        by_coord = {(x['topic'], x['partition'], x['offset']): x for x in tap.records}
        ck.check(g, 'outbox offset 与 Kafka 记录一致、payload sha256 未变',
                 all((x := by_coord.get((r['topic'], r['kafka_partition'], r['kafka_offset']))) is not None and x['mq_id'] == r['mq_message_id'] and x['value_sha256'] == r['payload_sha256'] for r in after))
        code, _, obj, _ = http('POST', rcv2.base + '/v1/mq/drain', {'max_items': 500}, auth)
        ck.check(g, '再次 drain 不重投（drained=0）', code == 200 and (obj or {}).get('drained') == 0, (code, (obj or {}).get('drained')))
        _, ev0 = mc.events[0]
        code, _, obj = post_event(rcv2.base, ev0, api_key=api_key)
        ck.check(g, '重启后重发同一事件 -> duplicate', code == 200 and (obj or {}).get('duplicate') is True, (code, obj))
        n_before = len(tap.records)
        tap.pump(5.0)
        ck.check(g, '重复事件不产生新的 Kafka 记录', len(tap.records) == n_before, (n_before, len(tap.records)))
        ordered = sorted([x for x in tap.records if x['session_id'] == mc.session_id], key=lambda x: x['timestamp_ms'])
        ck.check(g, '补投后 repo 报文 sendTime 与原消息时间一致（不是补投时刻）',
                 all(abs(int(x['timestamp_ms']) - mc.msgs[mc.key_of(x['payload']['messageId'])]['time'] * 1000) == 0 for x in ordered), [x['timestamp_ms'] for x in ordered])
        res['kafka_after_drain'] = len(tap.records)
        if mode == 'auto':
            logs = rcv2.main_log()
            ck.check(g, '日志可见后台补投线程启动与补投条数', '[MQ-OUTBOX] background retry started' in logs and 'background retry drained=' in logs)
    finally:
        rcv2.stop()
        tap.close()
    return res


def phase_d(args, ck: Checks, tag: str, out_dir: Path) -> dict[str, Any]:
    """资金成交 topic 兼容：MQ_TOPIC_REPO（旧）与 MQ_TOPIC_REPO_DEAL（显式）。"""
    res: dict[str, Any] = {}
    from huaxia.mq_publisher import _resolve_repo_deal_topic
    from huaxia.repo_parser.mq_format import get_configured_repo_topics

    g = 'repo-topic-compat:offline'
    cases = [
        ({}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO': COMPAT_LEGACY_TOPIC}, COMPAT_LEGACY_TOPIC),
        ({'MQ_TOPIC_REPO': COMPAT_LEGACY_TOPIC, 'MQ_TOPIC_REPO_DEAL': COMPAT_EXPLICIT_TOPIC}, COMPAT_EXPLICIT_TOPIC),
        ({'MQ_TOPIC_REPO': 'huaxia.parse.repo'}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO_DEAL': 'huaxia.parse.repo'}, 'huaxia.repo.deal'),
        ({'MQ_TOPIC_REPO': COMPAT_LEGACY_TOPIC, 'MQ_TOPIC_REPO_DEAL': 'huaxia.parse.repo'}, COMPAT_LEGACY_TOPIC),
    ]
    for env_c, exp in cases:
        pub = _resolve_repo_deal_topic(env_c)
        fmt = get_configured_repo_topics(env_c)['deal']
        ck.check(g, f'{env_c or "默认"}: mq_publisher.stats={pub} / mq_format 实际写出={fmt} / 期望={exp}', pub == exp and fmt == exp, {'stats': pub, 'producer': fmt})

    for label, extra_env, exp_topic in (
        ('legacy', {'MQ_TOPIC_REPO': COMPAT_LEGACY_TOPIC}, COMPAT_LEGACY_TOPIC),
        ('explicit', {'MQ_TOPIC_REPO': COMPAT_LEGACY_TOPIC, 'MQ_TOPIC_REPO_DEAL': COMPAT_EXPLICIT_TOPIC}, COMPAT_EXPLICIT_TOPIC),
    ):
        dtag = f'{tag}d{label[0]}'
        data_dir = Path(args.work_root) / f'{tag}-D-{label}'
        api_key = secrets.token_hex(16)
        money_self = f'hxm{dtag}'
        env = base_env(data_dir, kafka=args.bootstrap, api_key=api_key, public_only='0', extra={
            'QIDIAN_ACCOUNT_DOMAINS_JSON': json.dumps({money_self: 'money_market'}), **extra_env})
        tap = KafkaTap(args.bootstrap, [*ALL_TOPICS, COMPAT_LEGACY_TOPIC, COMPAT_EXPLICIT_TOPIC], dtag)
        tap.pump(2.0)
        rcv = Receiver(f'D-{label}', data_dir, args.port + 4, env)
        rcv.start()
        g = f'repo-topic-compat:{label}'
        try:
            cv = Conv(tag=dtag, label='md', self_id=money_self, peer_id='73001', peer_name='国泰海通', self_name='华夏资金交易员', t0=int(time.time()) - 300)
            cv.ev('01', '国泰海通的君德利A出7D，5000万，1.55%，发汇盈2号，押券1105001可以吗', sent=False)
            for _, ev in cv.events:
                post_event(rcv.base, ev, api_key=api_key)
            tap.wait_until(lambda r: any(x['topic'] == exp_topic for x in r), timeout_s=60, idle_s=4.0)
            got = sorted({x['topic'] for x in tap.records})
            res[label] = got
            ck.check(g, f'资金询价/成交写到 {exp_topic}，不写默认 huaxia.repo.deal',
                     exp_topic in got and 'huaxia.repo.deal' not in got, got)
            _, _, obj, _ = http('GET', rcv.base + '/v1/mq/messages?limit=5', None, {'Authorization': f'Bearer {api_key}'})
            st_topic = (((obj or {}).get('stats') or {}).get('topics') or {}).get('repo_deal')
            ck.check(g, f'/v1/mq stats.topics.repo_deal == {exp_topic}', st_topic == exp_topic, st_topic)
        finally:
            rcv.stop()
            tap.close()
    return res


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--bootstrap', default=os.environ.get('KAFKA_BOOTSTRAP_SERVERS') or '127.0.0.1:9092')
    ap.add_argument('--port', type=int, default=28281, help='A 阶段端口；B/C/D 依次 +1..+4')
    ap.add_argument('--phases', default='A,B,C,D')
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--wait', type=float, default=120.0, help='等待解析与投递的最长秒数')
    ap.add_argument('--race', action='store_true', default=True)
    ap.add_argument('--no-race', dest='race', action='store_false')
    ap.add_argument('--race-n', type=int, default=30)
    ap.add_argument('--work-root', default='/tmp/hx-kafka-e2e')
    ap.add_argument('--out-dir', default=str(ROOT / 'outputs' / 'kafka_e2e'))
    ap.add_argument('--tag', default='')
    ap.add_argument('--keep', action='store_true', help='保留临时数据目录')
    args = ap.parse_args()

    tag = args.tag or ('e2e' + time.strftime('%m%d%H%M%S') + secrets.token_hex(2))
    out_dir = Path(args.out_dir) / tag
    out_dir.mkdir(parents=True, exist_ok=True)
    Path(args.work_root).mkdir(parents=True, exist_ok=True)
    phases = {p.strip().upper() for p in args.phases.split(',') if p.strip()}
    if args.dry_run:
        phases = {'A'}
    ck = Checks()
    summary: dict[str, Any] = {'run_tag': tag, 'bootstrap': None if args.dry_run else args.bootstrap, 'phases': sorted(phases), 'started_at': time.strftime('%Y-%m-%d %H:%M:%S')}
    print(f'run_tag={tag} out_dir={out_dir}', flush=True)
    if not args.dry_run:
        from huaxia.kafka_wire import PureKafkaProducer
        probe = PureKafkaProducer(args.bootstrap, timeout_s=3).probe()
        ck.check('kafka', f'broker {args.bootstrap} 可达', probe.get('ok'), {k: v for k, v in probe.items() if k != 'ok'})
        if not probe.get('ok'):
            return 2
    a_res: dict[str, Any] = {}
    try:
        if 'A' in phases:
            a_res = phase_a(args, ck, tag, out_dir)
            summary['A'] = {k: v for k, v in a_res.items() if not k.startswith('_')}
        if 'B' in phases and a_res:
            summary['B'] = phase_b(args, ck, tag, out_dir, a_res)
        if 'C' in phases:
            summary['C'] = phase_c(args, ck, tag, out_dir, mode='auto')
            summary['C_manual'] = phase_c(args, ck, tag, out_dir, mode='manual')
        if 'D' in phases:
            summary['D'] = phase_d(args, ck, tag, out_dir)
    finally:
        summary['checks'] = ck.items
        n_pass = sum(1 for c in ck.items if c['ok'] is True)
        n_fail = sum(1 for c in ck.items if c['ok'] is False)
        summary['totals'] = {'pass': n_pass, 'fail': n_fail}
        (out_dir / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=1, default=str), encoding='utf-8')
        print(f'\n==== totals: PASS={n_pass} FAIL={n_fail} -> {out_dir / "summary.json"}', flush=True)
        for c in ck.items:
            if c['ok'] is False:
                print(f"  FAIL {c['group']} :: {c['name']}", flush=True)
        if not args.keep:
            for d in Path(args.work_root).glob(f'{tag}-*'):
                shutil.rmtree(d, ignore_errors=True)
    return 0 if n_fail == 0 else 1


if __name__ == '__main__':
    raise SystemExit(main())
