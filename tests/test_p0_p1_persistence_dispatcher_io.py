"""P0/P1 回归测试：持久化并发读与预序列化 (PERF-P1-3)、调度器公平性与防泄漏 (PERF-P1-4)、
多 UIN 本方交易员身份识别 (DIR-P0-2/DIR-P0-3)、以及资金 Kafka Excel 单遍扫描导出 (PERF-P1-6)。
"""
from __future__ import annotations

from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import os
from pathlib import Path
import sqlite3
import struct
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia import persistence
from huaxia.im_protocol import build_dispatch_payload, normalize_event
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore, _MySQLDriver, _SQLiteDriver
from huaxia.session_dispatcher import (
    SessionParallelDispatcher,
    make_money_market_step_handler,
    make_spot_bond_step_handler,
)
from huaxia.tester_batch_io import _role, import_workbook
from scripts import export_money_kafka_excel as kafka
from scripts.batch_checkpoint import ReportRows


def _make_turn_kwargs(
    *,
    domain: str = 'spot_bond',
    session_id: str = 'sess-1',
    turn_no: int = 1,
    mid: str = 'm-1',
    state: dict | None = None,
    states_by_date: dict | None = None,
    im_meta: dict | None = None,
    outbox_drafts: list[dict] | None = None,
) -> dict:
    now_iso = '2026-12-19T10:00:00.000Z'
    msg: dict = {
        'message_id': mid,
        'conversation_id': session_id,
        'source_account_id': '10001',
        'sender_id': '10001',
        'message_direction': 'sent',
        'message_time': '2026-12-19T18:00:00+08:00',
        'raw_text': f'turn {turn_no}',
        'content_type': 'text',
        'source_sequence': turn_no,
    }
    occ_ms = 1797674400000 + turn_no * 1000
    if im_meta is not None:
        msg['im'] = im_meta
        occ_ms = int(im_meta.get('time_ms') or occ_ms)
    return {
        'domain': domain,
        'session_id': session_id,
        'our_party': '华夏理财',
        'counterparty': '兴银理财',
        'session_epoch': '',
        'total_turns': turn_no,
        'state': state if state is not None else {'version': turn_no, 'inquiries': []},
        'history': [{'message_id': mid, 'raw_text': msg['raw_text']}],
        'states_by_date': states_by_date if states_by_date is not None else {},
        'histories_by_date': {},
        'created_at': now_iso,
        'updated_at': now_iso,
        'turn_no': turn_no,
        'execution_engine': 'dsl',
        'message': msg,
        'ui_view': {'processing_status': 'ok', 'elapsed_ms': 1.2},
        'engine_result': {'processing_status': 'ok', 'current_results': [], 'deal_results': []},
        'occurred_at_ms': occ_ms,
        'outbox_drafts': outbox_drafts,
    }


def _build_tlv_msg(text: str) -> bytes:
    body = text.encode('utf-16le')
    inner = struct.pack('<BH', 1, len(body)) + body
    outer = struct.pack('<BH', 1, len(inner)) + inner
    header = b'MSG\0' + b'\0' * 20 + struct.pack('<HH', 0, 0)
    return header + outer


class PersistencePerfP13Tests(unittest.TestCase):
    def test_sqlite_concurrent_readers_unblocked_by_active_write_tx_and_close_cleans_pool(self) -> None:
        with tempfile.TemporaryDirectory(prefix='hx-p1-3-sqlite-') as tmp:
            db_path = Path(tmp) / 'wal_pool.sqlite3'
            store = UnifiedRelationalStore.from_sqlite(db_path)
            try:
                store.save_config('k_init', {'v': 1})

                # 验证新增的两个索引在 SQLite 中已建立
                with store._driver.transaction(write=False) as cur:
                    cur.execute("SELECT name FROM sqlite_master WHERE type='index'")
                    idx_names = {r['name'] for r in cur.fetchall()}
                self.assertIn('ix_hx_qidian_msg_batch', idx_names)
                self.assertIn('ix_hx_qidian_msg_sid', idx_names)

                # 验证只读事务拒绝写操作（PRAGMA query_only=ON）
                with self.assertRaises(sqlite3.OperationalError):
                    with store._driver.transaction(write=False) as cur:
                        cur.execute("INSERT INTO hx_runtime_configs VALUES ('bad', '{}', '2026-12-19T00:00:00Z')")

                write_entered = threading.Event()
                release_write = threading.Event()
                nested_saw_uncommitted = []

                def _writer():
                    with store._driver.transaction(write=True) as cur:
                        cur.execute(
                            "INSERT OR REPLACE INTO hx_runtime_configs VALUES ('k_uncommitted', '{\"v\":2}', '2026-12-19T00:00:01Z')"
                        )
                        # 同线程嵌套 write=False 必须复用写连接，读到未提交的修改
                        nested_saw_uncommitted.append(store.load_config('k_uncommitted'))
                        write_entered.set()
                        release_write.wait(timeout=5.0)

                wt = threading.Thread(target=_writer)
                wt.start()
                self.assertTrue(write_entered.wait(timeout=3.0))

                # 写事务持锁暂停期间，多线程并发只读必须在极短时间内直接完成
                t0 = time.perf_counter()
                with ThreadPoolExecutor(max_workers=4) as ex:
                    futs = [ex.submit(store.load_config, 'k_init') for _ in range(8)]
                    results = [f.result(timeout=2.0) for f in futs]
                elapsed = time.perf_counter() - t0

                self.assertEqual(results, [{'v': 1}] * 8)
                self.assertLess(elapsed, 1.5, '只读事务不应被活动写锁阻塞')
                self.assertGreater(len(store._driver._reader_conns), 0)

                release_write.set()
                wt.join(timeout=3.0)
                self.assertEqual(nested_saw_uncommitted, [{'v': 2}])
                self.assertEqual(store.load_config('k_uncommitted'), {'v': 2})
            finally:
                store.close()
            self.assertEqual(len(store._driver._reader_conns), 0)

    def test_memory_sqlite_continues_on_shared_connection(self) -> None:
        store = UnifiedRelationalStore.from_sqlite(':memory:')
        self.addCleanup(store.close)
        store.save_config('mem_key', {'ok': True})
        self.assertEqual(store.load_config('mem_key'), {'ok': True})
        self.assertEqual(len(store._driver._reader_conns), 0)

    def test_record_turn_and_outbox_pre_serializes_json_outside_write_lock(self) -> None:
        store = UnifiedRelationalStore.from_sqlite(':memory:')
        self.addCleanup(store.close)

        in_write_tx = {'active': False}
        dumps_inside_tx = []
        orig_tx = store._driver.transaction
        orig_dumps = persistence._json_dumps

        from contextlib import contextmanager

        @contextmanager
        def spy_tx(*, write: bool = True):
            with orig_tx(write=write) as cur:
                if write:
                    in_write_tx['active'] = True
                try:
                    yield cur
                finally:
                    if write:
                        in_write_tx['active'] = False

        def spy_dumps(val):
            if in_write_tx['active']:
                dumps_inside_tx.append(type(val).__name__)
            return orig_dumps(val)

        kwargs = _make_turn_kwargs(
            session_id='pre-ser',
            turn_no=1,
            mid='m-pre-1',
            state={'version': 1, 'inquiries': [{'inquiry_id': 'INQ-1', 'status': 'active'}]},
            im_meta={'time_ms': 1797674401000, 'message_seq': 7},
            outbox_drafts=[
                {
                    'delivery_id': 'dlv-1',
                    'route': 'spot_inquiry',
                    'route_cn': '现券询价',
                    'target_url': '',
                    'payload': {'big': list(range(50))},
                }
            ],
        )
        with patch.object(store._driver, 'transaction', spy_tx), patch.object(persistence, '_json_dumps', spy_dumps):
            store.record_turn_and_outbox(**kwargs)

        self.assertEqual(dumps_inside_tx, [], f'写事务锁内不应执行重 JSON 序列化，实际={dumps_inside_tx}')

    def test_mysql_idle_gated_ping_overflow_cleanup_and_index_migration(self) -> None:
        created = []

        class FakeCursor:
            def __init__(self, conn):
                self._conn = conn
                self._rows = []

            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def close(self):
                pass

            def execute(self, sql, params=()):
                self._conn.executed.append(sql.strip())
                s_up = sql.strip().upper()
                if s_up.startswith('SELECT VERSION()'):
                    self._rows = [{'ver': '8.0.36'}]
                elif s_up.startswith('SHOW COLUMNS'):
                    self._rows = [{'Field': 'send_time_ms'}, {'Field': 'kafka_partition'}, {'Field': 'kafka_offset'}]
                elif s_up.startswith('SHOW INDEX'):
                    self._rows = [{'Key_name': n} for n in self._conn.indexes]
                elif s_up.startswith('CREATE INDEX'):
                    # Extract index name
                    parts = sql.strip().split()
                    self._conn.indexes.add(parts[2])
                    self._rows = []
                else:
                    self._rows = []

            def fetchone(self):
                return self._rows[0] if self._rows else None

            def fetchall(self):
                return list(self._rows)

        shared_indexes = {'PRIMARY', 'ix_hx_qidian_msg_queue', 'ix_hx_qidian_msg_session'}

        class FakeConn:
            def __init__(self):
                self.open = True
                self.ping_count = 0
                self.fail_ping = False
                self.executed = []
                self.indexes = shared_indexes
                created.append(self)

            def ping(self, reconnect=False):
                self.ping_count += 1
                if self.fail_ping or not self.open:
                    raise RuntimeError('MYSQL_GONE_AWAY')

            def cursor(self):
                return FakeCursor(self)

            def begin(self):
                pass

            def commit(self):
                pass

            def rollback(self):
                pass

            def close(self):
                self.open = False

        drv = _MySQLDriver(
            {'host': '127.0.0.1', 'database': 'hx'},
            connection_factory=FakeConn,
            pool_size=2,
            ping_idle_seconds=30.0,
        )
        self.addCleanup(drv.close)

        # 1) init_schema 创建全部 SCHEMA_INDEX_MIGRATIONS 缺失索引；第二次 init_schema 跳过不重复建
        drv.init_schema()
        self.assertIn('ix_hx_qidian_msg_batch', shared_indexes)
        self.assertIn('ix_hx_qidian_msg_sid', shared_indexes)
        create_idx_sqls = [s for s in created[0].executed if s.upper().startswith('CREATE INDEX')]
        self.assertEqual(len(create_idx_sqls), len(persistence.SCHEMA_INDEX_MIGRATIONS))
        drv.init_schema()
        create_idx_sqls_after = [s for s in created[0].executed if s.upper().startswith('CREATE INDEX')]
        self.assertEqual(len(create_idx_sqls_after), len(persistence.SCHEMA_INDEX_MIGRATIONS))

        # 2) 热路径连续 checkout/checkin 不触发 COM_PING
        c0 = drv._checkout()
        drv._checkin(c0)
        for _ in range(5):
            c = drv._checkout()
            self.assertIs(c, c0)
            drv._checkin(c)
        self.assertEqual(c0.ping_count, 0)

        # 3) 空闲超过 ping_idle_seconds 才触发 ping(False)；ping 失败自动剔除并重连
        drv._conn_last_used[id(c0)] = time.monotonic() - 35.0
        c_ok = drv._checkout()
        self.assertIs(c_ok, c0)
        self.assertEqual(c0.ping_count, 1)
        drv._checkin(c0)

        c0.fail_ping = True
        drv._conn_last_used[id(c0)] = time.monotonic() - 35.0
        c1 = drv._checkout()
        self.assertIsNot(c1, c0)
        self.assertFalse(c0.open)
        self.assertNotIn(c0, drv._all_conns)
        drv._checkin(c1)

        # 4) 连接池溢出连接 checkin 时关闭并从 _all_conns 剔除（不泄漏）
        held = [drv._checkout() for _ in range(5)]  # pool_size=2 -> 3 个溢出连接
        self.assertEqual(len(drv._all_conns), 5)
        for conn in held:
            drv._checkin(conn)
        self.assertEqual(len(drv._all_conns), 2)
        closed_overflow = [c for c in held if not c.open]
        self.assertEqual(len(closed_overflow), 3)

    def test_load_session_bounded_outbox_im_watermark_and_sticky_peek(self) -> None:
        store = UnifiedRelationalStore.from_sqlite(':memory:')
        self.addCleanup(store.close)

        # 空会话 -> peek 返回 None
        self.assertIsNone(store.peek_session_sticky_active('spot_bond', 's-sticky'))

        # 写入 3 轮：第 2 轮有更大 IM 水位，第 3 轮迟到 IM 报文不能降低水位
        for tno, t_ms, seq, status in (
            (1, 1797674410000, 10, 'active'),
            (2, 1797674420000, 20, 'active'),
            (3, 1797674415000, 15, 'filled'),
        ):
            outbox = [
                {
                    'delivery_id': f'dlv-t{tno}-r{r}',
                    'route': f'r{r}',
                    'target_url': '',
                    'payload': {'t': tno, 'r': r},
                }
                for r in range(3)
            ]
            store.record_turn_and_outbox(
                **_make_turn_kwargs(
                    domain='spot_bond',
                    session_id='s-sticky',
                    turn_no=tno,
                    mid=f'm-{tno}',
                    state={'version': tno, 'inquiries': [{'inquiry_id': 'INQ-1', 'status': status}]},
                    im_meta={'time_ms': t_ms, 'message_seq': seq},
                    outbox_drafts=outbox,
                )
            )
            if tno in (1, 2):
                self.assertTrue(store.peek_session_sticky_active('spot_bond', 's-sticky'))
            else:
                self.assertFalse(store.peek_session_sticky_active('spot_bond', 's-sticky'))

        # 资金跨日 states_by_date 中有未结案询价时 peek 也返回 True
        store.record_turn_and_outbox(
            **_make_turn_kwargs(
                domain='money_market',
                session_id='s-mm-date',
                turn_no=1,
                mid='mm-1',
                state={'version': 1, 'inquiries': [{'inquiry_id': 'M1', 'status': 'filled'}]},
                states_by_date={'2026-12-19': {'inquiries': [{'inquiry_id': 'M2', 'status': 'open'}]}},
            )
        )
        self.assertTrue(store.peek_session_sticky_active('money_market', 's-mm-date'))

        # 拦截 SQL 校验：load_session 不使用 LIKE '%"im":{%'，且 outbox 查询有 LIMIT
        executed_sqls: list[str] = []
        orig_tx = store._driver.transaction

        from contextlib import contextmanager

        @contextmanager
        def spy_read(*, write: bool = True):
            with orig_tx(write=write) as cur:
                orig_exec = cur.execute

                def rec_exec(sql, params=()):
                    executed_sqls.append(sql)
                    return orig_exec(sql, params)

                cur.execute = rec_exec
                yield cur

        with patch.object(store._driver, 'transaction', spy_read):
            loaded = store.load_session('spot_bond', 's-sticky', max_turns=2, max_outbox=4)

        self.assertIsNotNone(loaded)
        self.assertEqual(loaded['im_last_order'], (1797674420000, 20))
        self.assertEqual(len(loaded['turns']), 2)
        # 绝不出现全表 LIKE '%"im":{%'
        self.assertFalse(any('LIKE' in s.upper() for s in executed_sqls), executed_sqls)
        outbox_sqls = [s for s in executed_sqls if 'hx_downstream_outbox' in s]
        self.assertEqual(len(outbox_sqls), 1)
        self.assertIn('LIMIT', outbox_sqls[0].upper())

        # peek_session_sticky_active 仅查 hx_sessions
        executed_sqls.clear()
        with patch.object(store._driver, 'transaction', spy_read):
            self.assertFalse(store.peek_session_sticky_active('spot_bond', 's-sticky'))
        self.assertEqual(len(executed_sqls), 1)
        self.assertIn('hx_sessions', executed_sqls[0])

        # reset_session 清空 im_last_order 且 peek 返回 None
        store.reset_session('spot_bond', 's-sticky', 'ep-2')
        self.assertIsNone(store.peek_session_sticky_active('spot_bond', 's-sticky'))
        reloaded_reset = store.load_session('spot_bond', 's-sticky')
        self.assertNotIn('im_last_order', reloaded_reset)


class DispatcherAndTesterJobsPerfP14Tests(unittest.TestCase):
    def test_fair_cross_session_scheduling_prevents_bursty_starvation(self) -> None:
        order: list[str] = []
        first_started = threading.Event()
        allow_continue = threading.Event()

        def step(msg: dict, prev: str):
            mid = msg['message_id']
            order.append(mid)
            if mid == 'burst-0':
                first_started.set()
                allow_continue.wait(timeout=3.0)
            return {'mid': mid}, prev

        with SessionParallelDispatcher(step, max_workers=1) as disp:
            burst_futs = [disp.submit({'message_id': f'burst-{i}'}, session_key='S_burst') for i in range(5)]
            self.assertTrue(first_started.wait(timeout=3.0))
            fair_fut = disp.submit({'message_id': 'fair-0'}, session_key='S_fair')
            allow_continue.set()
            for f in [*burst_futs, fair_fut]:
                f.result(timeout=5.0)
            stats = disp.stats()

        # fair-0 必须在 burst-0 完成后即插队获得调度（早于 burst-1..4）
        self.assertEqual(order[0], 'burst-0')
        self.assertEqual(order[1], 'fair-0', f'突发会话不应饿死其他会话，实际顺序={order}')
        self.assertEqual([m for m in order if m.startswith('burst-')], [f'burst-{i}' for i in range(5)])
        self.assertEqual(stats['intra_session_violations'], 0)
        self.assertEqual(stats['max_intra_session_concurrency'], 1)

    def test_immediate_evict_session_after_future_result_without_sleep(self) -> None:
        with SessionParallelDispatcher(lambda m, p: ({'id': m['message_id']}, '{"ok":1}'), max_workers=4) as disp:
            for i in range(50):
                skey = f'imm-{i}'
                fut = disp.submit({'message_id': f'm-{i}'}, session_key=skey)
                fut.result(timeout=5.0)
                # 零 sleep 立即淘汰必须首次即成功
                self.assertTrue(disp.evict_session(skey), f'iteration {i} failed immediate evict')

    def test_exception_always_cleans_session_active_and_allows_recovery(self) -> None:
        attempts = {'n': 0}

        def flaky(msg: dict, prev: str):
            attempts['n'] += 1
            if attempts['n'] == 1:
                raise RuntimeError('BOOM_STEP')
            return {'ok': True, 'mid': msg['message_id']}, '{"recovered":true}'

        with SessionParallelDispatcher(flaky, max_workers=2) as disp:
            f1 = disp.submit({'message_id': 'fail-1'}, session_key='s-err')
            with self.assertRaisesRegex(RuntimeError, 'BOOM_STEP'):
                f1.result(timeout=5.0)
            self.assertNotIn('s-err', disp._session_active)
            self.assertTrue(disp.evict_session('s-err'))

            f2 = disp.submit({'message_id': 'ok-2'}, session_key='s-err')
            out = f2.result(timeout=5.0)
            self.assertEqual(out['result']['mid'], 'ok-2')
            self.assertTrue(disp.evict_session('s-err'))

    def test_step_handler_history_lru_bound_and_eviction_hook(self) -> None:
        class FakeDify:
            def parse(self, msg, prev_state, history, *_args, **_kwargs):
                return (
                    {
                        'message_id': msg['message_id'],
                        'conversation_id': msg.get('conversation_id') or msg.get('session_id'),
                        'processing_status': 'ok',
                        'state': {'seen': len(history) + 1},
                    },
                    {'workflow_run_id': 'r1', 'workflow_id': 'wf1'},
                )

        evicted_hook_keys: list[str] = []
        spot_handler = make_spot_bond_step_handler(dify_client=FakeDify(), max_history_sessions=3)
        money_handler = make_money_market_step_handler(dify_client=FakeDify(), max_history_sessions=3)

        with SessionParallelDispatcher(spot_handler, max_workers=2, on_evict=evicted_hook_keys.append) as disp:
            for i in range(5):
                skey = f'sp-{i}'
                disp.submit(
                    {'message_id': f'm-{i}', 'session_id': skey, 'conversation_id': skey, 'source_account_id': 'a'},
                    session_key=skey,
                ).result(timeout=5.0)
            # LRU 上限为 3，不应堆积到 5
            self.assertEqual(len(spot_handler._session_histories), 3)
            self.assertTrue(disp.evict_session('sp-4'))
            self.assertIn('sp-4', evicted_hook_keys)
            self.assertEqual(len(spot_handler._session_histories), 2)

        with SessionParallelDispatcher(money_handler, max_workers=2) as disp:
            for i in range(5):
                skey = f'mm-{i}'
                disp.submit(
                    {'message_id': f'm-{i}', 'session_id': skey, 'conversation_id': skey, 'source_account_id': 'a'},
                    session_key=skey,
                ).result(timeout=5.0)
            self.assertEqual(len(money_handler._money_histories), 3)
            self.assertTrue(disp.evict_session('mm-4'))
            self.assertEqual(len(money_handler._money_histories), 2)

    def test_tester_jobs_does_not_clash_with_parse_batch_session_scope(self) -> None:
        hub = SessionEngineHub(
            db_store=UnifiedRelationalStore.from_sqlite(':memory:'),
            engine_mode='dsl',
            llm_enabled=False,
            start_background_workers=False,
        )
        self.addCleanup(hub.close)

        # 1) parse_batch 先绑定带 source_account_id + conversation_id 的会话，再由 TesterJobs 提交同会话同账户消息
        # 旧实现会把 source_account_id/conversation_id 丢在 body 里且复用同一 session_key，触发 SESSION_SCOPE_MISMATCH
        batch_out = hub.parse_batch([
            {
                'domain': 'spot_bond',
                'session_id': 'shared-s1',
                'source_account_id': 'acc-10001',
                'conversation_id': 'shared-s1',
                'message_id': 'b-1',
                'raw_text': '你好',
            }
        ])
        self.assertEqual(batch_out['total_messages'], 1)

        code, turn = hub.tester_jobs.submit(
            {
                'domain': 'spot_bond',
                'session_id': 'shared-s1',
                'source_account_id': 'acc-10001',
                'conversation_id': 'shared-s1',
                'message_id': 't-1',
                'raw_text': '你好2',
            },
            wait=True,
        )
        self.assertEqual(code, 200, turn)

        # 2) 反序：TesterJobs 先执行，再 parse_batch 带显式 source_account_id + conversation_id 提交同 session_id
        code2, turn2 = hub.tester_jobs.submit(
            {
                'domain': 'money_market',
                'session_id': 'shared-s2',
                'source_account_id': 'acc-20002',
                'conversation_id': 'shared-s2',
                'message_id': 't-2',
                'raw_text': '借7D 5000w 1.65',
            },
            wait=True,
        )
        self.assertEqual(code2, 200, turn2)
        batch_out2 = hub.parse_batch([
            {
                'domain': 'money_market',
                'session_id': 'shared-s2',
                'source_account_id': 'acc-20002',
                'conversation_id': 'shared-s2',
                'message_id': 'b-2',
                'raw_text': '好的',
            }
        ])
        self.assertEqual(batch_out2['total_messages'], 1)

        # 3) reset_session 同步清理 tester:: 命名空间
        hub.reset_session('spot_bond', 'shared-s1')
        self.assertNotIn('tester::spot_bond::shared-s1', hub._dispatcher._processed_per_session)


class MultiUinIdentityIngressAndBatchIoTests(unittest.TestCase):
    def test_im_protocol_multi_uin_colleague_bot_broker_and_reply(self) -> None:
        profile = {
            'own_trader_uins': ['10002'],
            'own_bot_uins': ['99999'],
            'own_bot_name_patterns': ['华夏理财机器人'],
        }
        base = {
            'post_type': 'message',
            'message_type': 'group',
            'self_id': '10001',
            'group_id': '30001',
            'time': 1797674400,
            'message': '240011 bid 2.10 3000',
        }

        # 同机构同事 UIN -> sent / own_colleague
        col = normalize_event({**base, 'message_id': 'm1', 'message_seq': 1, 'user_id': '10002'}, identity_profile=profile)
        self.assertEqual(col['direction'], 'sent')
        self.assertEqual(col['message_direction'], 'sent')
        self.assertEqual(col['sender_party_role'], 'own_colleague')

        # 同事 UIN 私聊入站（无 target_id）不抛 TARGET_ID_REQUIRED，方向仍为 sent / own_colleague
        priv_col = normalize_event(
            {
                'post_type': 'message',
                'message_type': 'private',
                'self_id': '10001',
                'user_id': '10002',
                'message_id': 'm1p',
                'message_seq': 2,
                'time': 1797674401,
                'message': '我来报这个券',
            },
            identity_profile=profile,
        )
        self.assertEqual(priv_col['direction'], 'sent')
        self.assertEqual(priv_col['sender_party_role'], 'own_colleague')
        self.assertEqual(priv_col['peer_id'], '10002')

        # 机器人 UIN 与机器人昵称 -> sent / own_bot
        bot_uin = normalize_event({**base, 'message_id': 'm2', 'message_seq': 3, 'user_id': '99999'}, identity_profile=profile)
        self.assertEqual(bot_uin['direction'], 'sent')
        self.assertEqual(bot_uin['sender_party_role'], 'own_bot')

        bot_name = normalize_event(
            {**base, 'message_id': 'm3', 'message_seq': 4, 'user_id': '88888', 'sender': {'nickname': '华夏理财机器人-现券'}},
            identity_profile=profile,
        )
        self.assertEqual(bot_name['direction'], 'sent')
        self.assertEqual(bot_name['sender_party_role'], 'own_bot')

        # 显式 broker -> received / broker；外部对手 -> received / counterparty
        broker = normalize_event(
            {**base, 'message_id': 'm4', 'message_seq': 5, 'user_id': '20001', 'sender_party_role': 'broker'},
            identity_profile=profile,
        )
        self.assertEqual(broker['direction'], 'received')
        self.assertEqual(broker['sender_party_role'], 'broker')

        peer = normalize_event({**base, 'message_id': 'm5', 'message_seq': 6, 'user_id': '20002'}, identity_profile=profile)
        self.assertEqual(peer['direction'], 'received')
        self.assertEqual(peer['sender_party_role'], 'counterparty')

        # build_dispatch_payload 透传 sender_party_role 与 reply_snapshot 的同事方向
        rep_ev = normalize_event(
            {
                **base,
                'message_id': 'm6',
                'message_seq': 7,
                'user_id': '20002',
                'message': [
                    {'type': 'reply', 'data': {'id': 'm1', 'text': '240011 bid 2.10 3000', 'user_id': '10002'}},
                    {'type': 'text', 'data': {'text': '好的'}},
                ],
            },
            identity_profile=profile,
        )
        payload = build_dispatch_payload(rep_ev, 'spot_bond', identity_profile=profile)
        self.assertEqual(payload['message_direction'], 'received')
        self.assertEqual(payload['sender_party_role'], 'counterparty')
        self.assertEqual(payload['reply_snapshot']['message_direction'], 'sent')
        self.assertEqual(payload['reply_snapshot']['sender_party_role'], 'own_colleague')

    def test_windows_reader_and_redroid_reader_multi_uin_own_traders(self) -> None:
        win_root = ROOT / 'deploy' / 'intranet'
        if str(win_root) not in sys.path:
            sys.path.insert(0, str(win_root))
        from windows_reader.native import messages as win_messages
        from redroid_reader import source as redroid_source

        blob = _build_tlv_msg('240011 bid 2.10')
        row = (1, 1797674400, 12345, 10002, blob, None)
        no_images = lambda _dir, _descs: []

        # 默认未配置 OWN_TRADER_UINS：10002 != 10001 -> received
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('OWN_TRADER_UINS', None)
            m_default = win_messages.normalize_row(
                Path('synthetic') / '10001', 'group_30001', row, no_images, captured_at=1797674410, historical=False
            )
        self.assertEqual(m_default['direction'], 'received')
        self.assertEqual(m_default['transport_direction'], 'received')

        # 通过环境变量配置 OWN_TRADER_UINS -> sent / own_colleague
        with patch.dict(os.environ, {'OWN_TRADER_UINS': '10002, 10003'}):
            m_env = win_messages.normalize_row(
                Path('synthetic') / '10001', 'group_30001', row, no_images, captured_at=1797674410, historical=False
            )
        self.assertEqual(m_env['direction'], 'sent')
        self.assertEqual(m_env['transport_direction'], 'received')
        self.assertEqual(m_env['sender_party_role'], 'own_colleague')

        # 通过显式参数配置 own_trader_uins -> sent
        m_param = win_messages.normalize_row(
            Path('synthetic') / '10001', 'group_30001', row, no_images,
            captured_at=1797674410, historical=False, own_trader_uins=['10002'],
        )
        self.assertEqual(m_param['direction'], 'sent')
        self.assertEqual(m_param['sender_party_role'], 'own_colleague')

        # redroid_reader.source.wire
        r_row = {
            'pos': 1, 'id': 'r1', 'account_id': 'qd01', 'identity_epoch': 0, 'session_id': 'g1',
            'dir': 'in', 'type': 'text', 'sender_id': '10002', 'ts_ms': 1797674400000, 'received_ms': 1797674400000,
            'media_json': '[]', 'reply_json': None, 'revoked': 0, 'revoked_ms': None, 'source': 'qidian_db',
            'ext_msg_id': 'ext-1', 'kind': 'group', 'native_id': '30001', 'text': '借7D 5000w',
        }
        cfg_plain = SimpleNamespace(source='src1', slot='qd01', media=None)
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop('OWN_TRADER_UINS', None)
            w_default = redroid_source.wire(None, cfg_plain, '10001', 0, r_row)
        self.assertEqual(w_default['message_direction'], 'received')

        with patch.dict(os.environ, {'OWN_TRADER_UINS': '10002'}):
            w_env = redroid_source.wire(None, cfg_plain, '10001', 0, r_row)
        self.assertEqual(w_env['message_direction'], 'sent')
        self.assertEqual(w_env['sender_party_role'], 'own_colleague')

        cfg_uins = SimpleNamespace(source='src1', slot='qd01', media=None, own_trader_uins=['10002'])
        w_cfg = redroid_source.wire(None, cfg_uins, '10001', 0, r_row)
        self.assertEqual(w_cfg['message_direction'], 'sent')
        self.assertEqual(w_cfg['sender_party_role'], 'own_colleague')

    def test_tester_batch_io_role_resolves_org_columns_and_identity_profile(self) -> None:
        # 发送方机构为华夏理财 -> sent（即使姓名不是 交易员X）
        d1, our1, peer1 = _role({'sender': '张三', 'receiver': '李四', 'sender_org': '华夏理财', 'receiver_org': '兴银理财'}, '', 0, 2, '')
        self.assertEqual((d1, our1, peer1), ('sent', '张三', '李四'))

        # 发送方机构为兴银理财 -> received（即使姓名叫 交易员1！）
        d2, our2, peer2 = _role({'sender': '交易员1', 'receiver': '张三', 'sender_org': '兴银理财', 'receiver_org': '华夏理财'}, '', 0, 3, '')
        self.assertEqual((d2, our2, peer2), ('received', '张三', '交易员1'))

        # 外部同名近邻华夏银行 -> received
        d3, _, _ = _role({'sender': '交易员2', 'sender_org': '华夏银行', 'receiver_org': '华夏理财'}, '', 0, 4, '')
        self.assertEqual(d3, 'received')

        # 无机构列但命中 identity_profile 本方交易员 UIN 或姓名 -> sent
        prof = {'own_traders': [{'uin': '10002', 'name': '王五', 'enabled': True}]}
        self.assertEqual(_role({'sender': '10002'}, '', 0, 5, '', identity_profile=prof)[0], 'sent')
        self.assertEqual(_role({'sender': '王五'}, '', 0, 6, '', identity_profile=prof)[0], 'sent')
        self.assertEqual(_role({'sender': '陌生人'}, '', 0, 7, '', identity_profile=prof)[0], 'received')

        # 脱敏空机构列沿用旧正则，零回归
        self.assertEqual(_role({'sender': '交易员A'}, '', 0, 8, '')[0], 'sent')
        self.assertEqual(_role({'sender': '本方'}, '', 0, 9, '')[0], 'sent')
        self.assertEqual(_role({'sender': '我方'}, '', 0, 10, '')[0], 'sent')
        self.assertEqual(_role({'sender': 'broker李'}, '', 0, 11, '')[0], 'received')

        # 端到端 import_workbook 验证含 发送方机构 / 接收方机构 列
        from xml.sax.saxutils import escape
        from zipfile import ZipFile

        rows_data = [
            ['发送方', '接收方', '序号', '消息时间', '消息内容', '发送方机构', '接收方机构'],
            ['张三', '交易员1', '1', '2026-12-19 10:00:00', '240011 bid 2.10 3000', '华夏理财', '兴银理财'],
            ['交易员1', '张三', '2', '2026-12-19 10:01:00', 'done', '兴银理财', '华夏理财'],
        ]
        xml_rows = []
        for r_idx, row_vals in enumerate(rows_data, 1):
            cells = ''.join(
                f'<c r="{chr(65 + c_idx)}{r_idx}" t="inlineStr"><is><t>{escape(v)}</t></is></c>'
                for c_idx, v in enumerate(row_vals)
            )
            xml_rows.append(f'<row r="{r_idx}">{cells}</row>')
        buf = BytesIO()
        with ZipFile(buf, 'w') as zf:
            zf.writestr(
                '[Content_Types].xml',
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
                '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
                '</Types>',
            )
            zf.writestr(
                '_rels/.rels',
                '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
                '</Relationships>',
            )
            zf.writestr(
                'xl/workbook.xml',
                '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
                'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                '<sheets><sheet name="现券" sheetId="1" r:id="rId1"/></sheets></workbook>',
            )
            zf.writestr(
                'xl/_rels/workbook.xml.rels',
                '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
                '</Relationships>',
            )
            zf.writestr(
                'xl/worksheets/sheet1.xml',
                '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
                f'<sheetData>{"".join(xml_rows)}</sheetData></worksheet>',
            )
        _, items = import_workbook('org.xlsx', buf.getvalue(), mode='raw')
        self.assertEqual([it['direction'] for it in items], ['sent', 'received'])


class KafkaExportSinglePassPerfP16Tests(unittest.TestCase):
    @staticmethod
    def _clean_turn(i: int) -> dict:
        mid, session = f'm{i}', 's1'
        msg = {
            'conversation_id': session, 'message_id': mid, 'source_account_id': 'a',
            'sender_id': 'u', 'message_direction': 'sent', 'raw_text': f'turn-{i}',
            'message_time': '2026-12-18T10:30:00+08:00',
        }
        events = [
            ('quote.created' if i == 1 else 'quote.updated',
             {'quoteId': 'QT-20261218-ABCDEF-0001', 'version': i, 'status': 'active', 'ratePct': 1.65, 'amountWan': 5000}),
            ('inquiry.created' if i == 1 else 'deal.created',
             {'inquiryId': 'INQ-20261218-ABCDEF-0002', 'version': i, 'status': 'open' if i == 1 else 'confirmed',
              **({'dealId': 'DL-20261218-ABCDEF-0003', 'tradeDate': '20261218'} if i >= 2 else {})}),
            ('collateral.match.created' if i == 1 else 'collateral.match.updated',
             {'matchId': 'CM-20261218-ABCDEF-0001', 'inquiryId': 'INQ-20261218-ABCDEF-0002', 'version': i,
              'bonds': [{'bondCode': f'00000{i}.IB', 'bondName': f'债{i}', 'faceAmountWan': 1000, 'bondId': f'B{i}'}]}),
            ('collateral.verify.created' if i == 1 else 'collateral.verify.updated',
             {'verifyId': 'CV-20261218-ABCDEF-0002', 'matchId': 'CM-20261218-ABCDEF-0001',
              'inquiryId': 'INQ-20261218-ABCDEF-0002', 'version': i,
              'bonds': [{'bondCode': f'00000{i}.IB', 'bondName': f'债{i}', 'eligible': True, 'discount': '95%'}]}),
        ]
        stored = [
            {'eventId': f'mq-20261218-ABCDEF-{i:04}-{j:06}', 'eventType': typ,
             'eventTime': '2026-12-18T10:30:01+08:00', 'sendTime': '2026-12-18T10:30:00+08:00',
             'messageId': mid, 'sessionId': session, 'replyToMessageId': None, 'data': data}
            for j, (typ, data) in enumerate(events)
        ]
        return {
            'suite': 'repo_context', 'case_id': 'c1', 'turn_index': i, 'session_key': session,
            'execution': 'succeeded', 'expected': {}, 'comparison': {'full_match': True},
            'message': msg, 'result': {'repo_mq_messages': stored},
        }

    @patch('huaxia.repo_parser.mq_format._now_iso8601_cn', new=lambda: '2026-12-18T10:30:01+08:00')
    def test_single_pass_scan_count_and_exact_equivalence(self) -> None:
        turns = [self._clean_turn(i) for i in range(1, 5)]

        # 参考基线：公开 API 逐步构建
        ref_collected = kafka.collect_records(turns, mq_source='stored')
        ref_sheets = kafka.build_sheet_rows(ref_collected['records'])
        ref_bonds = kafka.build_bond_rows(ref_sheets)
        ref_fields = kafka.reconcile_fields(ref_sheets)
        ref_issues = kafka.validate_records(ref_sheets)
        ref_summary = kafka.build_summary_rows(
            turns, ref_collected, ref_sheets, ref_bonds, ref_fields, ref_issues, None, 'test-src'
        )

        # 用带计数器的 ReportRows 验证 _analyze_records_single_pass 仅顺序扫描 1 遍！
        class CountingReportRows(ReportRows):
            def __init__(self, fp):
                super().__init__(fp)
                self.read_count = 0

            def __getitem__(self, index):
                row = super().__getitem__(index)
                self.read_count += 1
                return row

        with tempfile.TemporaryDirectory() as tmp:
            with tempfile.TemporaryFile(dir=tmp) as fp_rec, \
                 tempfile.TemporaryFile(dir=tmp) as fp_b, \
                 tempfile.TemporaryFile(dir=tmp) as fp_i:
                disk_records = CountingReportRows(fp_rec)
                collected = kafka._collect_into(disk_records, turns, 'stored', 'none', True)
                total_records = len(disk_records)
                self.assertGreater(total_records, 0)
                self.assertEqual(disk_records.read_count, 0)

                pool = iter([ReportRows(fp_b), ReportRows(fp_i)])
                sheets, bond_rows, field_rows, issues, summary_stats = kafka._analyze_records_single_pass(
                    disk_records, lambda: next(pool)
                )
                # 核心性能断言：整个分析+分表+券明细+对账+校验+汇总，总计只读 disk_records 恰好 1 遍！
                self.assertEqual(disk_records.read_count, total_records)

                # build_summary_rows 使用 _summary_stats，对 disk_records 与 turns 的额外读取均为 0！
                summary_rows = kafka.build_summary_rows(
                    turns, collected, sheets, bond_rows, field_rows, issues, None, 'test-src',
                    _summary_stats=summary_stats,
                )
                self.assertEqual(disk_records.read_count, total_records)

                # 结果 100% 等价
                self.assertEqual(field_rows, ref_fields)
                self.assertEqual(list(bond_rows), ref_bonds)
                self.assertEqual(list(issues), ref_issues)
                self.assertEqual(summary_rows, ref_summary)
                for key, r_sh in ref_sheets.items():
                    self.assertEqual(sheets[key]['columns'], r_sh['columns'])
                    self.assertEqual(list(sheets[key]['rows']), r_sh['rows'])

    @patch('huaxia.repo_parser.mq_format._now_iso8601_cn', new=lambda: '2026-12-18T10:30:01+08:00')
    def test_single_pass_matches_reference_with_duplicate_event_ids_and_out_of_order_versions(self) -> None:
        t1 = self._clean_turn(1)
        t2 = self._clean_turn(2)
        # 故意构造乱序版本 + 重复 eventId + 未知 eventType + 额外字段
        t1['result']['repo_mq_messages'][0]['data']['version'] = 2
        t2['result']['repo_mq_messages'][0]['data']['version'] = 1
        t2['result']['repo_mq_messages'][0]['eventId'] = t1['result']['repo_mq_messages'][0]['eventId']
        t2['result']['repo_mq_messages'][0]['data']['extraTag'] = 'E1'
        t2['result']['repo_mq_messages'].append({
            'eventId': 'mq-20261218-ABCDEF-0002-999999',
            'eventType': 'mystery.event',
            'messageId': 'm2',
            'sessionId': 's1',
            'data': {},
        })
        turns = [t1, t2]

        ref_collected = kafka.collect_records(turns, mq_source='stored')
        ref_sheets = kafka.build_sheet_rows(ref_collected['records'])
        ref_bonds = kafka.build_bond_rows(ref_sheets)
        ref_fields = kafka.reconcile_fields(ref_sheets)
        ref_issues = kafka.validate_records(ref_sheets)
        ref_summary = kafka.build_summary_rows(
            turns, ref_collected, ref_sheets, ref_bonds, ref_fields, ref_issues, None, 'dup-src'
        )

        with tempfile.TemporaryDirectory() as tmp:
            out_xlsx = Path(tmp) / 'dup.xlsx'
            captured_sheets = {}
            orig_save = kafka.Workbook.save

            def spy_save(book, path):
                for sh in book.sheets:
                    captured_sheets[sh['name']] = list(sh['rows'])
                orig_save(book, path)

            with patch.object(kafka.Workbook, 'save', spy_save):
                rep = kafka.export_money_kafka_workbook(turns, out_xlsx, mq_source='stored', source_label='dup-src')

            self.assertEqual(captured_sheets['跑批统计汇总'], ref_summary)
            self.assertEqual(captured_sheets['字段对账'], ref_fields)
            self.assertEqual(captured_sheets['对券验券 券明细'], ref_bonds)
            self.assertEqual(captured_sheets['报文校验'], ref_issues)
            for spec in kafka.SHEET_SPECS:
                self.assertEqual(captured_sheets[spec['name']], ref_sheets[spec['key']]['rows'])
            self.assertEqual(rep['validation_issues'], len(ref_issues))
            self.assertIn('eventId 重复', rep['validation_issue_rules'])
            self.assertIn('version 连续', rep['validation_issue_rules'])


if __name__ == '__main__':
    unittest.main()
