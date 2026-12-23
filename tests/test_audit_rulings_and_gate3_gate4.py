"""专项回归：用户最新业务裁决 + Gate 3 并发/持久化/Kafka + Gate 4 Dify 传输边界/熔断器/ES 预算。"""
from __future__ import annotations

import copy
import io
import json
import socket
import tempfile
import threading
import time
import unittest
import urllib.error
from pathlib import Path

from huaxia import context_client, context_workflow, es_sync_fuzzy, guard, kafka_wire, media_store, mq_publisher, persistence, repo_rules, spot_bond_workflow, workflow_wire
from huaxia.context_amendments import am_labeled_account_field, am_paired_relay
from huaxia.identity import classify_institution_tier
from huaxia.spot_bond_context import _recent_context_source, process_spot_message
from huaxia.utterance import segment_utterance

ROOT = Path(__file__).resolve().parents[1]
BOND1 = '281256.SH 26远沐02'


def _spot_msg(conv: str, n: int, direction: str, text: str, **extra) -> dict:
    return {
        'message_id': f'{conv}-m{n}',
        'conversation_id': conv,
        'session_id': conv,
        'conversation_type': 'single',
        'message_time': f'2026-12-23T10:{n:02d}:00+08:00',
        'message_direction': direction,
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'raw_text': text,
        **extra,
    }


def _money_msg(conv: str, n: int, direction: str, text: str, **extra) -> dict:
    return {
        'message_id': f'{conv}-m{n}',
        'conversation_id': conv,
        'source_account_id': 'our',
        'sender_id': 'our' if direction == 'sent' else 'peer',
        'message_direction': direction,
        'message_time': f'2026-12-23T10:{n:02d}:00+08:00',
        'raw_text': text,
        **extra,
    }


class Step1NlpConditionalAndIntent11Tests(unittest.TestCase):
    """Step 1: 条件句 NLP 前置分句保持整句 + 1/11/111 顶层意图拦截。"""

    def test_conditional_clauses_never_split_at_nlp_layer(self) -> None:
        for phrase in (
            '不给改价，2000万成交',
            '改不了，2000万成交',
            '不给谈，26点吧',
            '不给谈的话；26点吧',
            '谈不下来，2.26 拿',
        ):
            with self.subTest(phrase=phrase):
                units = segment_utterance(phrase, 'spot')
                self.assertEqual(len(units), 1)

    def test_spot_conditional_phrases_gated_zero_mutation(self) -> None:
        r1 = process_spot_message(_spot_msg('sc', 1, 'received', f'3.0Y {BOND1} 2.30/2.26 3000/2000'), None)
        r2 = process_spot_message(_spot_msg('sc', 2, 'sent', '26远沐02 2.28 bid 2000'), r1['state'])
        for idx, phrase in enumerate((
            '不给改价，2000万成交',
            '改不了，2000万成交',
            '不给谈，26点吧',
            '不给谈的话；26点吧',
            '谈不下来，2.26 拿',
            '实在不行，2000万成交',
        )):
            with self.subTest(phrase=phrase):
                rx = process_spot_message(_spot_msg('sc', 3 + idx, 'sent', phrase), copy.deepcopy(r2['state']))
                gates = set(rx['message_analysis']['gate_reasons'])
                self.assertTrue(gates & {'CONDITIONAL', 'NEGATION'}, gates)
                self.assertEqual(rx['deal_results'], [])
                self.assertEqual(rx['state']['inquiries'][0]['fields'], r2['state']['inquiries'][0]['fields'])

    def test_top_level_intent_intercepts_ones_in_spot_and_money(self) -> None:
        r1 = process_spot_message(_spot_msg('p11', 1, 'received', f'3.0Y {BOND1} 2.30/2.26 3000/2000'), None)
        r2 = process_spot_message(_spot_msg('p11', 2, 'sent', '26远沐02 2.28 bid 2000'), r1['state'])
        for idx, phrase in enumerate(('11，稍等', '我看下，11', '11 281256.SH', '281256.SH 11', '11？？')):
            with self.subTest(domain='spot', phrase=phrase):
                rx = process_spot_message(_spot_msg('p11', 3 + idx, 'received', phrase), copy.deepcopy(r2['state']))
                gates = set(rx['message_analysis']['gate_reasons'])
                self.assertTrue(gates & {'ACK_DIGITS', 'QUESTION'}, gates)
                self.assertEqual(rx['state']['inquiries'][0]['fields']['counter_yield_pct'], 2.26)

        m1 = _money_msg('m11', 1, 'sent', '青禾2号出隔夜 5000万 1.80')
        o1 = context_workflow.prepare_context(json.dumps(m1, ensure_ascii=False), '{}')
        for idx, phrase in enumerate(('11，稍等', '111，我看下', '我看下，11', '11，怎么发？', '11？？')):
            with self.subTest(domain='money', phrase=phrase):
                mx = _money_msg('m11', 2 + idx, 'received', phrase)
                ox = context_workflow.prepare_context(json.dumps(mx, ensure_ascii=False), o1['state_json'])
                self.assertEqual(ox['fast'], 'yes')
                st = json.loads(ox['state_json'])
                self.assertEqual(st['inquiries'][0]['fields']['rate_pct'], 1.80)


class Step2BusinessRulingsTests(unittest.TestCase):
    """Step 2: 0.1万与裸0.1、成交价有/无引用改价、撤单阶段边界、CB-8、跨日时间戳、P1-01/02/06/07/08/09。"""

    def test_explicit_sub_1wan_allowed_and_bare_decimal_is_yi(self) -> None:
        self.assertEqual(repo_rules.parse_amount_expression('0.1万')[0], 0.1)
        self.assertEqual(repo_rules.parse_amount_expression('0.5万')[0], 0.5)
        self.assertEqual(repo_rules.parse_amount_expression('5000元')[0], 0.5)
        self.assertEqual(repo_rules.parse_amount_expression('1000元')[0], 0.1)
        self.assertEqual(repo_rules.parse_amount_expression('3,500.25元')[0], 0.350025)
        self.assertEqual(repo_rules.parse_amount_expression('1亿+0.1万')[0], 10000.1)
        self.assertEqual(repo_rules.parse_amount_expression('0.1')[0], 1000.0)
        self.assertEqual(repo_rules.parse_amount_expression('0.2')[0], 2000.0)
        self.assertEqual(repo_rules.parse_amount_expression('0.5')[0], 5000.0)
        self.assertIsNone(repo_rules.parse_amount_expression('0.00005+1亿')[0])
        self.assertEqual(guard.amount_to_wan('0.1万'), 0.1)
        self.assertEqual(guard.amount_to_wan('5000元'), 0.5)
        self.assertEqual(guard.amount_to_wan('0.1'), 1000.0)

        # 资金低利率 0.85 不被误抢为金额
        spans_rate, _ = repo_rules.amount_expression_spans('出隔夜 0.85 5000万', domain='money')
        self.assertEqual([s[2] for s in spans_rate], [5000.0])
        spans_bare, _ = repo_rules.amount_expression_spans('出隔夜 0.1 1.80', domain='money')
        self.assertEqual([s[2] for s in spans_bare], [1000.0])

        # 现券净价 100元 bid 3000 保留净价 100.0 + 数量 3000.0；0.1万 / 5000元 / 裸 0.1 均准确解析
        rc = process_spot_message(_spot_msg('am1', 1, 'sent', '250205.IB 100元 bid 3000'), None)
        self.assertEqual(rc['state']['inquiries'][0]['fields']['net_price'], 100.0)
        self.assertEqual(rc['state']['inquiries'][0]['fields']['volume_wan'], 3000.0)

        r01w = process_spot_message(_spot_msg('am2', 1, 'sent', '240210.IB 24国开10 2.15 bid 0.1万'), None)
        self.assertEqual(r01w['state']['inquiries'][0]['fields']['volume_wan'], 0.1)

        r5k = process_spot_message(_spot_msg('am3', 1, 'sent', '240210.IB 24国开10 2.15 bid 5000元'), None)
        self.assertEqual(r5k['state']['inquiries'][0]['fields']['volume_wan'], 0.5)

        r01 = process_spot_message(_spot_msg('am4', 1, 'sent', '240210.IB 24国开10 2.15 bid 0.1'), None)
        self.assertEqual(r01['state']['inquiries'][0]['fields']['volume_wan'], 1000.0)

    def test_deal_price_amend_unreferenced_locked_vs_referenced_allowed_and_multifield_atomic(self) -> None:
        d1 = process_spot_message(
            _spot_msg('dp', 1, 'received', f'{BOND1} 2.25 3000万 今天+0 青禾证券 卖给 华夏合盈31号 约定号901'),
            None,
        )
        base_deal = d1['state']['deals'][0]

        # 无引用成交阶段改价 -> DEAL_LOCKED
        du = process_spot_message(_spot_msg('dp', 2, 'sent', '价格改为2.30'), copy.deepcopy(d1['state']))
        self.assertIn('DEAL_LOCKED', du['message_analysis']['gate_reasons'])
        self.assertEqual(du['state']['deals'][0]['fields']['yield_pct'], 2.25)

        # 无引用多字段混合锁定项 -> 整条原子拒绝，零部分落账
        for idx, txt in enumerate((
            '产品改为华夏合盈32号\n成交价格改为2.30',
            '清算改为明天+0\n方向改为ofr',
            '你方产品改为华夏合盈32号\n价格改为2.30',
        )):
            with self.subTest(txt=txt):
                dm = process_spot_message(_spot_msg('dp', 3 + idx, 'sent', txt), copy.deepcopy(d1['state']))
                self.assertIn('DEAL_LOCKED', dm['message_analysis']['gate_reasons'])
                self.assertEqual(dm['state']['deals'][0]['version'], base_deal['version'])
                self.assertEqual(dm['state']['deals'][0]['fields']['our_account_raw'], '华夏合盈31号')

        # 明确引用成交单改价 -> 允许改价，版本 +1
        dr = process_spot_message(
            _spot_msg('dp', 10, 'sent', '价格改为2.30', reply_to_message_id='dp-m1'),
            copy.deepcopy(d1['state']),
        )
        self.assertEqual(dr['state']['deals'][0]['fields']['yield_pct'], 2.30)
        self.assertEqual(dr['state']['deals'][0]['version'], base_deal['version'] + 1)

        # 明确引用成交单改方向 -> 仍锁定 DEAL_LOCKED
        dr_dir = process_spot_message(
            _spot_msg('dp', 11, 'sent', '方向改为ofr', reply_to_message_id='dp-m1'),
            copy.deepcopy(d1['state']),
        )
        self.assertIn('DEAL_LOCKED', dr_dir['message_analysis']['gate_reasons'])
        self.assertEqual(dr_dir['state']['deals'][0]['fields']['our_direction'], base_deal['fields']['our_direction'])

        # 明确引用行情报价改价 -> 允许改价
        q1 = process_spot_message(_spot_msg('qp', 1, 'received', f'3.0Y {BOND1} --/2.25 --/3000 中债估值:2.23'), None)
        q2 = process_spot_message(_spot_msg('qp', 2, 'received', '价格改为2.30', reply_to_message_id='qp-m1'), q1['state'])
        self.assertEqual(q2['state']['quotes'][0]['fields']['ofr_yield_pct'], 2.30)

    def test_cancel_boundary_and_cb8_readonly_snapshot(self) -> None:
        # 询报价阶段无引用说撤单 -> 不处理
        ci1 = process_spot_message(_spot_msg('ci', 1, 'sent', f'{BOND1} 2.25 bid 3000'), None)
        ci2 = process_spot_message(_spot_msg('ci', 2, 'sent', '撤单'), copy.deepcopy(ci1['state']))
        self.assertNotEqual(ci2['state']['inquiries'][0]['status'], 'cancelled')
        self.assertIn('NO_TARGET', ci2['message_analysis']['gate_reasons'])

        # 成交阶段无引用说撤单 -> 撤当前唯一成交
        d1 = process_spot_message(
            _spot_msg('cd', 1, 'received', f'{BOND1} 2.25 3000万 今天+0 青禾证券 卖给 华夏合盈31号 约定号902'),
            None,
        )
        cd2 = process_spot_message(_spot_msg('cd', 2, 'sent', '撤单'), copy.deepcopy(d1['state']))
        self.assertEqual(cd2['state']['deals'][0]['status'], 'withdrawn')

        # 明确引用成交单说撤单 -> 撤被引成交
        cd3 = process_spot_message(
            _spot_msg('cd', 3, 'sent', '撤单', reply_to_message_id='cd-m1'),
            copy.deepcopy(d1['state']),
        )
        self.assertEqual(cd3['state']['deals'][0]['status'], 'withdrawn')

        # CB-8 无状态 reply_snapshot 绝不合成可变成交/询价
        cb8 = process_spot_message(
            _spot_msg(
                'cb8', 1, 'sent', '撤单',
                reply_to_message_id='ghost-m0',
                reply_snapshot={
                    'message_id': 'ghost-m0',
                    'message_direction': 'received',
                    'raw_text': f'{BOND1} 2.25 3000万 今天+0 青禾证券 卖给 华夏合盈31号 约定号999',
                },
            ),
            None,
        )
        self.assertEqual(cb8['state']['deals'], [])
        self.assertEqual(cb8['issues'][0]['code'], 'REFERENCE_TARGET_CONFLICT')

    def test_p0_06_slash_and_epoch_timestamps_rollover(self) -> None:
        r1 = process_spot_message(
            _spot_msg('ts', 1, 'sent', f'{BOND1} 2.25 bid 3000', message_time='2026/12/22 10:00:00'),
            None,
        )
        r2 = process_spot_message(
            _spot_msg('ts', 2, 'sent', f'{BOND1} 2.28 bid 2000', message_time='2026/12/23 09:00:00'),
            r1['state'],
        )
        self.assertEqual(r2['state']['inquiries'][0]['status'], 'expired')
        self.assertEqual(r2['state']['inquiries'][1]['status'], 'inquiring')

    def test_p1_01_post_deal_reopen_and_p1_02_nengchu_3k(self) -> None:
        d1 = process_spot_message(
            _spot_msg('re', 1, 'received', f'{BOND1} 2.25 3000万 今天+0 青禾证券 卖给 华夏合盈31号 约定号903'),
            None,
        )
        for idx, phrase in enumerate(('继续要', '还要', '要', 'tkn')):
            with self.subTest(phrase=phrase):
                rx = process_spot_message(_spot_msg('re', 2 + idx, 'sent', phrase), copy.deepcopy(d1['state']))
                self.assertEqual(len(rx['state']['inquiries']), 1)
                inf = rx['state']['inquiries'][0]['fields']
                self.assertEqual(inf['our_direction'], 'bid')
                self.assertIsNone(inf['yield_pct'])
                self.assertIsNone(inf['volume_wan'])

        # P1-02: 能出 3k 更新 ofr_volume_wan=3000（不编造对手收益率），不测「不给3k」
        r1 = process_spot_message(_spot_msg('nc1', 1, 'received', f'3.0Y {BOND1} --/2.14 --/2000 中债估值:2.13'), None)
        r2 = process_spot_message(_spot_msg('nc1', 2, 'sent', '26远沐02 2.145 bid'), r1['state'])
        r3 = process_spot_message(_spot_msg('nc1', 3, 'received', '问'), r2['state'])
        r4 = process_spot_message(_spot_msg('nc1', 4, 'received', '能出 3k'), r3['state'])
        f4 = r4['state']['inquiries'][0]['fields']
        self.assertEqual(f4['counter_volume_wan'], 3000.0)
        self.assertEqual(f4['ofr_volume_wan'], 3000.0)
        self.assertEqual(f4['counter_yield_pct'], 2.14)
        self.assertIsNone(r4['state']['inquiries'][0].get('counter_price_basis'))

        fq1 = process_spot_message(_spot_msg('nc2', 1, 'sent', f'{BOND1} 有吗'), None)
        fq2 = process_spot_message(_spot_msg('nc2', 2, 'received', '能出 3k'), fq1['state'])
        ff = fq2['state']['inquiries'][0]['fields']
        self.assertEqual(ff['our_direction'], 'bid')
        self.assertEqual(ff['counter_volume_wan'], 3000.0)
        self.assertEqual(ff['ofr_volume_wan'], 3000.0)
        self.assertIsNone(ff['counter_yield_pct'])

    def test_p1_06_07_08_09_identity_and_context(self) -> None:
        # P1-06: _recent_context_source 跳过透明考虑语与纯券名
        st = {
            'sources': {
                'm1': {'message_id': 'm1', 'raw_text': '281256.SH 2.25 bid 3000'},
                'm2': {'message_id': 'm2', 'raw_text': '你看看'},
                'm3': {'message_id': 'm3', 'raw_text': '281256.SH'},
                'm4': {'message_id': 'm4', 'raw_text': '好的'},
            },
            'bond_anchors': {
                '281256': {'bond_key': '281256', 'bond_code': '281256', 'bond_name': '26远沐02', 'aliases': ['281256.SH']},
            },
        }
        src = _recent_context_source(st, 'm4')
        self.assertIsNotNone(src)
        self.assertEqual(src['message_id'], 'm1')

        # P1-08: 中诚信托【】归外部 Tier 0；独立 【】 在开启兼容时仍为 Tier 2
        self.assertEqual(classify_institution_tier('中诚信托【】', {'enable_test_mask_aliases': True}), 0)
        self.assertEqual(classify_institution_tier('【】', {'enable_test_mask_aliases': True}), 2)

        # P1-09: received 单侧本方户含外部受托字样但无本方强证据时不得翻转为 our_account_raw
        recv_msg = {'message_direction': 'received', 'raw_text': '本方户：某外部耀世1号'}
        self.assertEqual(am_labeled_account_field('本方', recv_msg, value='某外部耀世1号'), 'counterparty_account_raw')
        self.assertFalse(am_paired_relay({'message_direction': 'received', 'raw_text': '本方户：某外部耀世1号 对方户：青禾证券'}))

        # P1-07: 资金单方自确认不得落账为成交
        m1 = _money_msg('uni', 1, 'sent', '青禾2号出隔夜 5000万 1.80')
        o1 = context_workflow.prepare_context(json.dumps(m1, ensure_ascii=False), '{}')
        m2 = _money_msg('uni', 2, 'sent', '好的，成交')
        o2 = context_workflow.prepare_context(json.dumps(m2, ensure_ascii=False), o1['state_json'])
        self.assertEqual(json.loads(o2['deal_results_json']), [])


class Gate3ConcurrencyPersistenceKafkaTests(unittest.TestCase):
    """Gate 3: MediaStore 锁序、MySQL 丢弃故障连接与信号量、8 索引、Kafka 半开重连与 outcome_unknown 保护。"""

    def test_p0_10_media_store_releases_file_lock_before_db_and_awaiting_release_outside_tx(self) -> None:
        lock_held_during_db = []

        class SpyStore:
            def __init__(self, ms: media_store.MediaStore):
                self.ms = ms
                self.recorded = []
                self.deleted = []

            def record_file(self, meta: dict) -> bool:
                lk = self.ms._file_lock(meta['file_id'])
                got = lk.acquire(blocking=False)
                if got:
                    lk.release()
                lock_held_during_db.append(('record_file', not got))
                self.recorded.append(meta['file_id'])
                return True

            def delete_file(self, fid: str) -> bool:
                lk = self.ms._file_lock(fid)
                got = lk.acquire(blocking=False)
                if got:
                    lk.release()
                lock_held_during_db.append(('delete_file', not got))
                self.deleted.append(fid)
                return True

        with tempfile.TemporaryDirectory() as td:
            ms = media_store.MediaStore(Path(td) / 'media')
            spy = SpyStore(ms)
            ms.db_store = spy
            saved = ms.save({'data': b'hello-huaxia-audit', 'filename': 'a.txt'})
            self.assertTrue(ms.purge(saved['file_id']))
            self.assertEqual(lock_held_during_db, [('record_file', False), ('delete_file', False)])

            # 验证 release_im_messages_awaiting_file 在写事务外调用 verify_fn
            db = persistence.UnifiedRelationalStore.from_sqlite(Path(td) / 'store.db')
            try:
                in_write_tx = []
                orig_tx = db._driver.transaction
                write_depth = [0]

                from contextlib import contextmanager

                @contextmanager
                def wrapped_tx(*, write=True):
                    if write:
                        write_depth[0] += 1
                    try:
                        with orig_tx(write=write) as c:
                            yield c
                    finally:
                        if write:
                            write_depth[0] -= 1

                db._driver.transaction = wrapped_tx
                fid = 'a' * 64
                with orig_tx(write=True) as cur:
                    cur.execute(
                        "INSERT INTO hx_qidian_messages (message_id, source_id, batch_id, domain, session_id, immutable_sha256, status, "
                        "required_files_json, dispatch_json, occurred_at_ms, created_at, updated_at) "
                        "VALUES ('m-aw-1', 's1', 'b1', 'spot_bond', 'sess1', 'sha1', 'awaiting_file', ?, '{}', 1000, '2026-12-23T00:00:00Z', '2026-12-23T00:00:00Z')",
                        (json.dumps([fid]),),
                    )
                released = db.release_im_messages_awaiting_file(fid, lambda _id: (in_write_tx.append(write_depth[0]), {'ok': True})[1])
                self.assertEqual(released, 1)
                self.assertEqual(in_write_tx, [0])
            finally:
                db.close()

    def test_p0_11_mysql_driver_discards_errored_conn_and_bounds_concurrency(self) -> None:
        created = []

        class FakeCursor:
            def __init__(self, conn):
                self.conn = conn

            def execute(self, sql, params=None):
                if 'BOOM' in sql:
                    raise RuntimeError('MYSQL_QUERY_BOOM')

            def fetchone(self):
                return {'ver': '8.0.35'}

            def close(self):
                pass

        class FakeConn:
            def __init__(self, idx):
                self.idx = idx
                self.closed = False
                self.open = True

            def begin(self):
                pass

            def cursor(self):
                return FakeCursor(self)

            def commit(self):
                pass

            def rollback(self):
                pass

            def close(self):
                self.closed = True
                self.open = False

        def factory():
            c = FakeConn(len(created) + 1)
            created.append(c)
            return c

        drv = persistence._MySQLDriver(connection_factory=factory, pool_size=2, max_connections=2)
        try:
            with self.assertRaises(RuntimeError):
                with drv.transaction(write=True) as cur:
                    cur.execute('SELECT BOOM')
            self.assertTrue(created[0].closed)
            self.assertTrue(drv._pool.empty())

            # 下一次事务拿到全新健康连接
            with drv.transaction(write=True) as cur:
                cur.execute('SELECT 1')
            self.assertEqual(len(created), 2)
            self.assertFalse(created[1].closed)
        finally:
            drv.close()

        # 验证 8 个热路径二级索引均已纳入 SCHEMA_INDEX_MIGRATIONS
        idx_names = {row[1] for row in persistence.SCHEMA_INDEX_MIGRATIONS}
        for required in (
            'ix_hx_messages_msgid', 'ix_hx_messages_review', 'ix_hx_inquiries_bond',
            'ix_hx_outbox_msg', 'ix_hx_message_images_msg', 'ix_hx_mq_outbox_due',
            'ix_hx_mq_outbox_topic', 'ix_hx_mq_outbox_sendtime',
        ):
            self.assertIn(required, idx_names)

    def test_p0_12_kafka_stale_idle_and_close_wait_detection_and_outcome_unknown_retry(self) -> None:
        # 1) 半开 CLOSE_WAIT 连接在发包前被检测并关闭
        s_client, s_server = socket.socketpair()
        try:
            conn = kafka_wire._KafkaTcpConn('127.0.0.1', 9092)
            conn._sock = s_client
            conn._last_io_mono = time.monotonic()
            self.assertFalse(conn._is_conn_stale_or_closed_unlocked())
            # 模拟空闲超 120s
            conn._last_io_mono = time.monotonic() - 125.0
            self.assertTrue(conn._is_conn_stale_or_closed_unlocked())
            # 恢复新鲜时间戳，由服务端关闭写端制造 CLOSE_WAIT
            conn._last_io_mono = time.monotonic()
            s_server.close()
            time.sleep(0.02)
            self.assertTrue(conn._is_conn_stale_or_closed_unlocked())
        finally:
            try:
                s_client.close()
            except OSError:
                pass
            try:
                s_server.close()
            except OSError:
                pass

        # 2) outcome_unknown 默认不重投，仅 confirm_unknown=True 时允许人工重投
        calls = []

        def transport(topic, key, raw_bytes):
            calls.append((topic, key, raw_bytes))
            return True

        pub = mq_publisher.MqQueuePublisher(transport=transport)
        payload = {'event_id': 'ev-unk', 'topic': 'huaxia.spot.deal', 'body': {'x': 1}}
        p_json = json.dumps(payload, ensure_ascii=False, separators=(',', ':'))
        import hashlib
        p_sha = hashlib.sha256(p_json.encode('utf-8')).hexdigest()
        rec = {
            'mq_message_id': 'mq-unk-1', 'event_id': 'ev-unk', 'domain': 'spot_bond',
            'route': 'spot_deal', 'session_id': 's1', 'topic': 'huaxia.spot.deal',
            'parser_service': 'spot', 'partition_key': 's1',
            'payload_json': p_json, 'payload_sha256': p_sha,
            'status': 'outcome_unknown', 'attempts': 1, 'send_time_ms': 1700000000000,
        }
        pub._by_id['mq-unk-1'] = dict(rec)
        blocked = pub.retry_by_id('mq-unk-1')
        self.assertEqual(blocked['status'], 'outcome_unknown')
        self.assertEqual(len(calls), 0)
        confirmed = pub.retry_by_id('mq-unk-1', confirm_unknown=True)
        self.assertEqual(confirmed['status'], 'published')
        self.assertEqual(len(calls), 1)


class Gate4DifyWireCircuitBreakerEsTests(unittest.TestCase):
    """Gate 4: 每类解压上限、Dify 沙箱 Traceback 识别与熔断隔离、ES 轮次预算与 plan 精确优先排序。"""

    def test_workflow_wire_per_kind_decompression_limits(self) -> None:
        self.assertEqual(workflow_wire._WIRE_KIND_MAX_BYTES['message'], 2 * 1024 * 1024)
        self.assertEqual(workflow_wire._WIRE_KIND_MAX_BYTES['history'], 4 * 1024 * 1024)
        self.assertEqual(workflow_wire._WIRE_KIND_MAX_BYTES['master_data'], 8 * 1024 * 1024)

    def test_dify_business_error_code_traceback_and_http_error_drain(self) -> None:
        tb = 'Traceback (most recent call last):\n  File "<string>", line 10\nValueError: INVALID_BUSINESS_INPUT\n'
        self.assertTrue(context_client._business_error_code(tb))
        self.assertTrue(context_client._business_error_code('ContextError: CONVERSATION_SCOPE_MISMATCH'))
        self.assertFalse(context_client._business_error_code('upstream connection reset by peer'))

        # 超过 4096 字节的 JSON 错误正文仍可完整解码，且不含裸 max_length 误判
        big_pad = 'x' * 5000
        body = json.dumps({'code': 'invalid_param', 'message': f'{big_pad} field max_length check'}).encode('utf-8')
        err = urllib.error.HTTPError('http://dify/v1/workflows/run', 400, 'Bad Request', {}, io.BytesIO(body))
        code, _msg = context_client._extract_dify_http_error(err)
        self.assertEqual(code, 'invalid_param')

    def test_prepare_spot_prompt_progressive_trimming_under_75k(self) -> None:
        anchors = {
            f'b{i}': {
                'bond_key': f'b{i}', 'bond_code': f'25000{i}', 'bond_name': f'25测试债{i}',
                'aliases': [f'alias-{i}-{j}-' + 'x' * 60 for j in range(25)],
            }
            for i in range(40)
        }
        st = {
            'schema_version': '1.0', 'version': 1, 'conversation_id': 'trim-1',
            'business_date': '2026-12-23', 'seen_message_ids': [], 'sources': {},
            'inquiries': [], 'quotes': [], 'deals': [], 'fuzzy_inquiries': [],
            'bond_anchors': anchors, 'focus_inquiry_id': None, 'focus_quote_id': None,
        }
        msg = _spot_msg('trim-1', 1, 'sent', '测一下超长上下文裁剪 ' + 'A' * 20000)
        out = spot_bond_workflow.prepare_spot_prompt(
            json.dumps(msg, ensure_ascii=False),
            json.dumps(st, ensure_ascii=False),
        )
        self.assertLess(len(out['payload_json']), 75000)

    def test_es_plan_ranking_prefers_exact_over_higher_bm25_fuzzy_and_turn_deadline(self) -> None:
        svc = es_sync_fuzzy.EsFuzzyService(es_base_url='http://127.0.0.1:9', es_timeout=10.0)
        # 1) plan 排序：exact(score=1.0, es_score=5.0) 击败 fuzzy(score=0.80, es_score=25.0)
        fake_res = {
            'matches': [
                {
                    'entity_id': 'plan:fuzzy', 'primary_key': 'F', 'entity_type': 'plan',
                    'entity_type_label': '理财计划', 'matched_on': 'name', 'matched_field_label': '全称',
                    'matched_value': '青云8号甲', 'match_stage': 'fuzzy', 'match_stage_label': '模糊',
                    'full_name': '青云8号甲', 'short_name': '青云8号甲', 'code': 'F',
                    'start': 0, 'end': 4, 'score': 0.80, 'es_score': 25.0,
                },
                {
                    'entity_id': 'plan:exact', 'primary_key': 'E', 'entity_type': 'plan',
                    'entity_type_label': '理财计划', 'matched_on': 'name', 'matched_field_label': '全称',
                    'matched_value': '青云8号', 'match_stage': 'exact', 'match_stage_label': '精确',
                    'full_name': '青云8号', 'short_name': '青云8号', 'code': 'E',
                    'start': 0, 'end': 4, 'score': 1.0, 'es_score': 5.0,
                },
            ]
        }
        svc.fuzzy_match_cached = lambda *a, **kw: fake_res
        best = svc.lookup_best_entity('青云8号', ('plan',))
        self.assertIsNotNone(best)
        self.assertEqual(best['primary_key'], 'E')

        # 2) turn_deadline 耗尽时 _search_remote_es 立即抛 MatchDeadline 不再发起网络调用
        svc._local_tls.turn_deadline = time.monotonic() - 1.0
        try:
            with self.assertRaises(es_sync_fuzzy.MatchDeadline):
                svc._search_remote_es([{'text': '250205', 'start': 0, 'end': 6, 'source': 'code_token'}], ['bond'])
        finally:
            svc._local_tls.turn_deadline = None


class DifyStorageGovernanceTests(unittest.TestCase):
    """Dify 1.18 三层存储治理回归（--compact CLI 默认、触发器 SQL、Slim 仓储子类与运维脚本）。"""

    def test_slim_repository_strips_graph_without_mutating_domain_model(self) -> None:
        import importlib.util
        from types import SimpleNamespace

        repo_file = ROOT / 'deploy' / 'dify' / 'huaxia_slim_workflow_execution_repository.py'
        spec = importlib.util.spec_from_file_location('huaxia_slim_repo_test', repo_file)
        mod = importlib.util.module_from_spec(spec)
        assert spec and spec.loader
        spec.loader.exec_module(mod)

        seen_graphs = []

        orig_base_method = mod._BaseWorkflowExecutionRepository._to_db_model
        try:
            def fake_to_db_model(self_inner, domain_model):
                seen_graphs.append(domain_model.graph)
                return SimpleNamespace(graph='should-be-replaced' if domain_model.graph else None)

            mod._BaseWorkflowExecutionRepository._to_db_model = fake_to_db_model
            dm = SimpleNamespace(graph={'nodes': [{'id': 'n1'}], 'edges': []})
            db_model = mod.SlimSQLAlchemyWorkflowExecutionRepository()._to_db_model(dm)
            self.assertEqual(db_model.graph, '{"nodes":[],"edges":[]}')
            self.assertEqual(seen_graphs, [None])
            self.assertEqual(dm.graph, {'nodes': [{'id': 'n1'}], 'edges': []})
        finally:
            mod._BaseWorkflowExecutionRepository._to_db_model = orig_base_method

    def test_trigger_sql_and_maintenance_script_and_compact_cli_default(self) -> None:
        from scripts import dify_storage_maintenance

        sql = dify_storage_maintenance.build_install_trigger_sql()
        self.assertIn('strip_workflow_run_graph', sql)
        self.assertIn('trg_strip_workflow_run_graph', sql)
        self.assertIn('BEFORE INSERT OR UPDATE ON workflow_runs', sql)
        self.assertIn('TRUNCATE TABLE', dify_storage_maintenance.TRUNCATE_RUNS_SQL)
        self.assertIn('workflow_runs', dify_storage_maintenance.TRUNCATE_RUNS_SQL)

        with tempfile.TemporaryDirectory() as td:
            from scripts import build_shim_workflows
            import yaml

            out_dir = Path(td) / 'compact-out'
            paths = build_shim_workflows.main(['--output-dir', str(out_dir), '--profile', 'bank'])
            spot_doc = yaml.safe_load(paths['spot'].read_text(encoding='utf-8'))
            node_ids = {n['id'] for n in spot_doc['workflow']['graph']['nodes']}
            self.assertNotIn('preimg', node_ids)
            self.assertNotIn('prejoin', node_ids)
            self.assertEqual([nid for nid in node_ids if nid.endswith('merge')], ['textmerge'])


if __name__ == '__main__':
    unittest.main()
