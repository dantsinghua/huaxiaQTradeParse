"""回归测试：代码评审 0568622 发现的 4 个 P0 缺陷修复验证。

- P0-1: spot_bond_context._message_epoch_hours 缺少 import math 导致时间戳崩溃，及未补零斜杠日期返回 None
- P0-2: spot_bond_context._confirm_ticket_groups 部分分笔兜底被 _is_focus_closed 屏蔽致原询价未结案
- P0-3: msg_receiver_service._parse_turn 同步路径遇远端 purge=True 提前 pop _sessions 致双锁并发竞态
- P0-4: media_store.MediaStore.verify 缩进错误致持文件锁调用 db_store.delete_file（AB-BA 死锁），并保留并发补传不丢文件
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
import tempfile
import threading
import unittest

from huaxia import media_store, persistence
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.spot_bond_context import _message_epoch_hours, process_spot_message


class TestReview0568622P0Fixes(unittest.TestCase):
    def test_p0_1_spot_epoch_and_unpadded_slash_timestamps(self) -> None:
        ts_sec = 1766455200
        ts_ms = ts_sec * 1000
        ts_us = ts_sec * 1_000_000
        expected_h = ts_sec / 3600.0

        self.assertAlmostEqual(_message_epoch_hours(ts_sec), expected_h, places=6)
        self.assertAlmostEqual(_message_epoch_hours(ts_ms), expected_h, places=6)
        self.assertAlmostEqual(_message_epoch_hours(ts_us), expected_h, places=6)
        self.assertAlmostEqual(_message_epoch_hours(str(ts_ms)), expected_h, places=6)
        self.assertIsNone(_message_epoch_hours(float('nan')))
        self.assertIsNone(_message_epoch_hours(float('inf')))
        self.assertIsNone(_message_epoch_hours(float('-inf')))

        tz8 = timezone(timedelta(hours=8))
        expected_slash = datetime(2026, 1, 5, 10, 0, 0, tzinfo=tz8).timestamp() / 3600.0
        self.assertAlmostEqual(_message_epoch_hours('2026/1/5 10:00:00'), expected_slash, places=6)
        self.assertAlmostEqual(_message_epoch_hours('2026-1-5 10:00:00'), expected_slash, places=6)

        expected_single_hms = datetime(2026, 12, 5, 9, 5, 3, tzinfo=tz8).timestamp() / 3600.0
        self.assertAlmostEqual(_message_epoch_hours('2026/12/5 9:5:3'), expected_single_hms, places=6)
        self.assertAlmostEqual(_message_epoch_hours('2026/12/5 9:05:03'), expected_single_hms, places=6)

        # 端到端调用 process_spot_message 传入数值毫秒时间戳与纯数字字符串不抛 NameError
        r1 = process_spot_message(
            {
                'message_id': 'm-p0-1a',
                'conversation_id': 'sess-p0-1',
                'raw_text': '250205.IB 25国开05 2.25 bid 5000',
                'message_direction': 'sent',
                'message_time': ts_ms,
            },
            None,
        )
        self.assertEqual(r1['processing_status'], 'ok')
        r2 = process_spot_message(
            {
                'message_id': 'm-p0-1b',
                'conversation_id': 'sess-p0-1',
                'raw_text': '250205.IB 25国开05 2.25 ofr 3000',
                'message_direction': 'received',
                'message_time': str(ts_ms + 60_000),
            },
            r1['state'],
        )
        self.assertEqual(r2['processing_status'], 'ok')

    def test_p0_2_confirm_ticket_groups_partial_group_closes_inquiry_consistently(self) -> None:
        t1 = process_spot_message(
            {
                'message_id': 'm-p0-2-1',
                'conversation_id': 'sess-p0-2',
                'raw_text': '250205.IB 25国开05 2.25 bid 5000',
                'message_direction': 'sent',
                'counterparty_institution': '青禾证券',
                'message_time': '2026-12-23 10:00:00',
            },
            None,
        )
        self.assertEqual(len(t1['state']['inquiries']), 1)
        inq_id = t1['state']['inquiries'][0]['inquiry_id']

        # 2 条不同产品分笔 + 1 条与第 2 条完全一致的重复腿（会被 seen_legs 跳过，触发 _confirm_ticket_groups 部分分笔兜底）
        t2 = process_spot_message(
            {
                'message_id': 'm-p0-2-2',
                'conversation_id': 'sess-p0-2',
                'raw_text': (
                    '1) 250205.IB 25国开05 2.25 2000万 今天+0 青禾证券 卖给 华夏合盈31号\n'
                    '2) 250205.IB 25国开05 2.25 1000万 今天+0 青禾证券 卖给 华夏合盈32号\n'
                    '2) 250205.IB 25国开05 2.25 1000万 今天+0 青禾证券 卖给 华夏合盈32号'
                ),
                'message_direction': 'received',
                'counterparty_institution': '青禾证券',
                'message_time': '2026-12-23 10:01:00',
            },
            t1['state'],
        )
        deals = t2['state']['deals']
        self.assertEqual(len(deals), 2)
        self.assertTrue(all(d.get('inquiry_id') == inq_id for d in deals))
        total_credited = sum(float(d.get('credited_volume_wan') or 0.0) for d in deals)
        self.assertAlmostEqual(total_credited, 3000.0, places=6)
        self.assertTrue(
            all((d.get('proposal_before_confirmation') or {}).get('volume_wan') == 5000.0 for d in deals)
        )

        inq = t2['state']['inquiries'][0]
        self.assertEqual(inq['status'], 'filled')
        self.assertTrue(inq.get('deal_locked'))
        self.assertAlmostEqual(float(inq['fields']['filled_volume_wan']), 3000.0, places=6)
        self.assertAlmostEqual(float(inq['fields']['volume_wan']), 3000.0, places=6)
        self.assertAlmostEqual(float(inq['fields']['remaining_volume_wan']), 0.0, places=6)
        self.assertEqual(inq.get('closed_deal_ids'), [d['deal_id'] for d in deals])
        self.assertNotIn('closed_deal_id', inq)
        # 多笔分笔不得设置单一末笔，避免无指向应答错选单笔
        self.assertIsNone(t2['state'].get('last_closed_deal_id'))

    def test_p0_2_confirm_ticket_groups_single_unique_leg_sets_closed_deal_id(self) -> None:
        t1 = process_spot_message(
            {
                'message_id': 'm-p0-2b-1',
                'conversation_id': 'sess-p0-2b',
                'raw_text': '250205.IB 25国开05 2.25 bid 5000',
                'message_direction': 'sent',
                'counterparty_institution': '青禾证券',
                'message_time': '2026-12-23 10:00:00',
            },
            None,
        )
        inq_id = t1['state']['inquiries'][0]['inquiry_id']

        # 同一条消息内两条完全相同的单据（第 2 条被 seen_legs 跳过），仅剩 1 笔有效唯一成交
        t2 = process_spot_message(
            {
                'message_id': 'm-p0-2b-2',
                'conversation_id': 'sess-p0-2b',
                'raw_text': (
                    '1) 250205.IB 25国开05 2.25 2000万 今天+0 青禾证券 卖给 华夏合盈31号\n'
                    '1) 250205.IB 25国开05 2.25 2000万 今天+0 青禾证券 卖给 华夏合盈31号'
                ),
                'message_direction': 'received',
                'counterparty_institution': '青禾证券',
                'message_time': '2026-12-23 10:01:00',
            },
            t1['state'],
        )
        deals = t2['state']['deals']
        self.assertEqual(len(deals), 1)
        self.assertEqual(deals[0]['inquiry_id'], inq_id)
        self.assertAlmostEqual(float(deals[0]['credited_volume_wan']), 2000.0, places=6)
        inq = t2['state']['inquiries'][0]
        self.assertEqual(inq['status'], 'filled')
        self.assertTrue(inq.get('deal_locked'))
        self.assertAlmostEqual(float(inq['fields']['filled_volume_wan']), 2000.0, places=6)
        self.assertEqual(inq.get('closed_deal_id'), deals[0]['deal_id'])
        self.assertEqual(t2['state'].get('last_closed_deal_id'), deals[0]['deal_id'])

    def test_p0_3_sync_purge_reload_keeps_session_registered_and_serialized(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = persistence.UnifiedRelationalStore.from_sqlite(Path(td) / 'store.db')
            hub = SessionEngineHub(
                engine_mode='dsl',
                llm_enabled=False,
                db_store=db,
                kafka_bootstrap_servers='',
                start_background_workers=False,
            )
            try:
                base_msg = {
                    'domain': 'spot_bond',
                    'session_id': 'sess-p0-3',
                    'message_direction': 'sent',
                    'counterparty_institution': '兴业银行',
                    'message_time': '2026-12-23 10:00:00',
                }
                hub.parse_message({**base_msg, 'message_id': 'm-p0-3-0', 'raw_text': '250205.IB 2.25 bid 3000'})
                with hub._registry_lock:
                    orig_live = hub._sessions[('spot_bond', 'sess-p0-3')]

                # 模拟其他进程/外部实例执行 purge=True 清库，导致 head != cached 且 load_session 返回 None
                self.assertTrue(db.reset_session('spot_bond', 'sess-p0-3', 'remote-ep', purge=True))

                entered_reset = threading.Event()
                release_reset = threading.Event()
                b_seen_sessions: list[int] = []
                in_flight_locks = 0
                max_concurrent_inside = 0
                probe_lock = threading.Lock()

                orig_make_summary = hub._make_session_summary
                orig_get_or_create = hub._get_or_create_session
                reset_hooked = [False]

                def hooked_make_summary(sess):
                    # 仅在同步路径 loaded is None 重置阶段（此时 total_turns == 0 且尚未走出 lock）触发并发探针
                    if not reset_hooked[0] and sess is orig_live and sess.get('total_turns') == 0:
                        reset_hooked[0] = True
                        entered_reset.set()
                        release_reset.wait(timeout=3.0)
                    return orig_make_summary(sess)

                def hooked_get_or_create(domain, session_id, *args, **kwargs):
                    sess = orig_get_or_create(domain, session_id, *args, **kwargs)
                    if domain == 'spot_bond' and session_id == 'sess-p0-3':
                        b_seen_sessions.append(id(sess))
                    return sess

                orig_run_engine = hub._run_spot_engine

                def hooked_run_engine(*args, **kwargs):
                    nonlocal in_flight_locks, max_concurrent_inside
                    with probe_lock:
                        in_flight_locks += 1
                        if in_flight_locks > max_concurrent_inside:
                            max_concurrent_inside = in_flight_locks
                    try:
                        return orig_run_engine(*args, **kwargs)
                    finally:
                        with probe_lock:
                            in_flight_locks -= 1

                hub._make_session_summary = hooked_make_summary
                hub._get_or_create_session = hooked_get_or_create
                hub._run_spot_engine = hooked_run_engine

                def run_b():
                    assert entered_reset.wait(timeout=3.0)
                    # 验证此时会话对象仍在注册表中，绝未被 pop 出去
                    with hub._registry_lock:
                        present = hub._sessions.get(('spot_bond', 'sess-p0-3'))
                    # 稍后放行 A；在放行前先让 B 进入 parse_message 获取同一把锁并排队等待
                    def _unblock():
                        threading.Event().wait(0.08)
                        release_reset.set()
                    t_unblock = threading.Thread(target=_unblock, daemon=True)
                    t_unblock.start()
                    res_b = hub.parse_message({
                        **base_msg,
                        'message_id': 'm-p0-3-2',
                        'raw_text': '250205.IB 2.24 bid 4000',
                        'message_time': '2026-12-23 10:02:00',
                    })
                    t_unblock.join(timeout=2.0)
                    return present, res_b

                with ThreadPoolExecutor(max_workers=2) as pool:
                    fa = pool.submit(
                        hub.parse_message,
                        {
                            **base_msg,
                            'message_id': 'm-p0-3-1',
                            'raw_text': '250205.IB 2.25 bid 5000',
                            'message_time': '2026-12-23 10:01:00',
                        },
                    )
                    fb = pool.submit(run_b)
                    ra = fa.result(timeout=6.0)
                    present_during_reset, rb = fb.result(timeout=6.0)

                self.assertIs(present_during_reset, orig_live)
                self.assertEqual(set(b_seen_sessions), {id(orig_live)})
                self.assertEqual(max_concurrent_inside, 1)
                self.assertEqual(ra['engine_result']['processing_status'], 'ok')
                self.assertEqual(rb['engine_result']['processing_status'], 'ok')
                with hub._registry_lock:
                    final_sess = hub._sessions[('spot_bond', 'sess-p0-3')]
                self.assertIs(final_sess, orig_live)
                self.assertEqual(final_sess['total_turns'], 2)
            finally:
                hub.close()
                db.close()

    def test_p0_4_media_store_verify_releases_file_lock_before_db_delete_and_preserves_reupload(self) -> None:
        def _is_lock_free_from_other_thread(lock: threading.RLock) -> bool:
            result = [False]

            def _probe() -> None:
                got = lock.acquire(blocking=False)
                if got:
                    lock.release()
                    result[0] = True

            t = threading.Thread(target=_probe)
            t.start()
            t.join(timeout=2.0)
            return result[0]

        class CrossThreadSpyDb:
            def __init__(self, ms: media_store.MediaStore):
                self.ms = ms
                self.events: list[tuple[str, bool]] = []

            def record_file(self, meta: dict) -> bool:
                free = _is_lock_free_from_other_thread(self.ms._file_lock(meta['file_id']))
                self.events.append(('record_file', free))
                return True

            def delete_file(self, fid: str) -> bool:
                free = _is_lock_free_from_other_thread(self.ms._file_lock(fid))
                self.events.append(('delete_file', free))
                return True

        with tempfile.TemporaryDirectory() as td:
            # 1) 验证 verify() 清理损坏文件时，在调用 db_store.delete_file() 前已完全释放 _file_lock（跨线程实测）
            ms = media_store.MediaStore(Path(td) / 'media1')
            spy = CrossThreadSpyDb(ms)
            ms.db_store = spy
            item = {'data': b'p0-4-media-payload', 'name': 'x.png'}
            saved = ms.save(item)
            fid = saved['file_id']
            ms._blob_path(fid).write_bytes(b'')  # 制造损坏空文件

            chk = ms.verify(fid)
            self.assertFalse(chk['ok'])
            self.assertEqual(chk['reason'], 'FILE_EMPTY_CORRUPTED')
            self.assertTrue(chk['corrupted_purged'])
            self.assertFalse(chk['purge_failed'])
            self.assertEqual(spy.events, [('record_file', True), ('delete_file', True)])
            self.assertTrue(all(not d for d in ms._stripe_damage_tokens))

            # 2) 验证并发补传竞态：verify() 释放文件锁后、purge() 落盘前若有并发 save() 补传成功，不得误删新文件和新 DB 记录
            ms2 = media_store.MediaStore(Path(td) / 'media2')
            spy2 = CrossThreadSpyDb(ms2)
            ms2.db_store = spy2
            fid2 = ms2.save(item)['file_id']
            ms2._blob_path(fid2).write_bytes(b'')
            orig_purge = ms2.purge
            entered_purge = threading.Event()
            reupload_done = threading.Event()

            def slow_purge(key: str) -> bool:
                entered_purge.set()
                assert reupload_done.wait(timeout=4.0)
                return orig_purge(key)

            def do_reupload() -> None:
                assert entered_purge.wait(timeout=4.0)
                ms2.save(item)
                reupload_done.set()

            ms2.purge = slow_purge
            with ThreadPoolExecutor(max_workers=2) as pool:
                fv = pool.submit(ms2.verify, fid2)
                fr = pool.submit(do_reupload)
                vr = fv.result(timeout=6.0)
                fr.result(timeout=6.0)

            self.assertFalse(vr['ok'])
            self.assertFalse(vr['corrupted_purged'])
            # 刚补传的完整文件完好无损，且未误调用 delete_file 删掉新 DB 记录
            self.assertTrue(ms2.verify(fid2)['ok'])
            self.assertEqual(ms2.read(fid2), item['data'])
            self.assertEqual(
                [ev for ev in spy2.events if ev[0] == 'delete_file'],
                [],
            )
            self.assertTrue(all(not d for d in ms2._stripe_damage_tokens))

    def test_batch_import_five_col_identity_scenarios(self) -> None:
        from io import BytesIO
        from openpyxl import Workbook, load_workbook
        from huaxia.tester_batch_io import import_workbook, template_bytes

        def make_gold_wb(rows, extra_headers=()):
            wb = load_workbook(BytesIO(template_bytes('gold', domain='spot_bond', layout='legacy')))
            ws = wb.active
            if ws.max_row > 1:
                ws.delete_rows(2, ws.max_row - 1)
            base_cols = ws.max_column
            for idx, hdr in enumerate(extra_headers, start=1):
                ws.cell(row=1, column=base_cols + idx, value=hdr)
            for row_vals in rows:
                ws.append(list(row_vals))
            buf = BytesIO()
            wb.save(buf)
            return buf.getvalue()

        two_rows = [
            ['bb', 'QQ用户', 1, '2025-12-03 16:42:56', '242580011.IB 25工行永续债01BC 2.2575 ofr 5000'],
            ['QQ用户', 'bb', 2, '2025-12-03 16:43:05', '问'],
        ]
        gold_bytes = make_gold_wb(two_rows)

        # 场景1：未配置本方发言人/UIN -> 导入阶段直接拒收，禁止同会话翻转 our 触发 CROSS_CONVERSATION_HISTORY
        with self.assertRaisesRegex(ValueError, '无法识别本方'):
            import_workbook('gold_bb.xlsx', gold_bytes, 'auto', '', domain='spot_bond')

        # 场景2：表单填写了与收发双方均不匹配的错误本方交易员 -> 直接拒收，禁止两侧都落 received 翻转 our
        with self.assertRaisesRegex(ValueError, '本方身份必须与收发一方一致'):
            import_workbook('gold_bb.xlsx', gold_bytes, 'auto', '张三', domain='spot_bond')

        # 场景3：收发双方均命中本方身份配置 -> 报身份冲突，禁止静默误判
        both_own_profile = {
            'own_traders': [
                {'uin': '10001', 'name': 'bb', 'enabled': True},
                {'uin': '10002', 'name': 'QQ用户', 'enabled': True},
            ],
        }
        with self.assertRaisesRegex(ValueError, '本方身份冲突'):
            import_workbook(
                'gold_bb.xlsx', gold_bytes, 'auto', '', domain='spot_bond', identity_profile=both_own_profile
            )

        # 场景4：表单显式指定 trader='bb' -> 导入通过且全会话 our 保持一致
        mode, items = import_workbook('gold_bb.xlsx', gold_bytes, 'auto', 'bb', domain='spot_bond')
        self.assertEqual(mode, 'gold')
        self.assertEqual([it['direction'] for it in items], ['sent', 'received'])
        self.assertEqual({it['our'] for it in items}, {'bb'})
        self.assertEqual({it['peer'] for it in items}, {'QQ用户'})

        # 场景5：通过本方交易员配置（identity_profile）识别 'bb' -> 无需手工填 trader 也能导入且 our 恒定
        bb_profile = {'own_traders': [{'uin': '10001', 'name': 'bb', 'enabled': True}]}
        mode_p, items_p = import_workbook(
            'gold_bb.xlsx', gold_bytes, 'auto', '', domain='spot_bond', identity_profile=bb_profile
        )
        self.assertEqual(mode_p, 'gold')
        self.assertEqual([it['direction'] for it in items_p], ['sent', 'received'])
        self.assertEqual({it['our'] for it in items_p}, {'bb'})

        # 场景6：带可选“会话”列的旧五列标注表，未登记双方 -> 同样直接拒收
        wb_opt = make_gold_wb(
            [
                ['bb', 'QQ用户', 1, '2025-12-03 16:42:56', '242580011.IB 2.25 ofr 5000'] + [''] * 14 + ['sess-opt'],
                ['QQ用户', 'bb', 2, '2025-12-03 16:43:05', '问'] + [''] * 14 + ['sess-opt'],
            ],
            extra_headers=('会话',),
        )
        with self.assertRaisesRegex(ValueError, '无法识别本方'):
            import_workbook('gold_opt.xlsx', wb_opt, 'auto', '', domain='spot_bond')

        # 场景7：旧四列（无接收人列）向后兼容
        wb4 = load_workbook(BytesIO(template_bytes('gold', domain='spot_bond', layout='legacy')))
        ws4 = wb4.active
        if ws4.max_row > 1:
            ws4.delete_rows(2, ws4.max_row - 1)
        ws4.delete_cols(2, 1)  # 去掉第2列“接收人”
        ws4.append(['对手A', 1, '2025-12-03 16:42:56', '242580011.IB 2.25 ofr 5000'])
        buf4 = BytesIO()
        wb4.save(buf4)
        mode4, items4 = import_workbook('legacy4.xlsx', buf4.getvalue(), 'auto', '张三', domain='spot_bond')
        self.assertEqual(mode4, 'gold')
        self.assertEqual(items4[0]['direction'], 'received')
        self.assertEqual((items4[0]['our'], items4[0]['peer']), ('张三', '对手A'))

        # 场景8：原始五列无批注模板，未登记双方 -> 直接拒收
        wb_raw = load_workbook(BytesIO(template_bytes('raw', domain='spot_bond', layout='legacy')))
        ws_raw = wb_raw.active
        if ws_raw.max_row > 1:
            ws_raw.delete_rows(2, ws_raw.max_row - 1)
        ws_raw.append(['bb', 'QQ用户', 1, '2025-12-03 16:42:56', '242580011.IB 2.25 ofr 5000'])
        buf_raw = BytesIO()
        wb_raw.save(buf_raw)
        with self.assertRaisesRegex(ValueError, '无法识别本方'):
            import_workbook('raw_bb.xlsx', buf_raw.getvalue(), 'auto', '', domain='spot_bond')

    def test_tester_jobs_failure_classification_scenarios(self) -> None:
        import urllib.error
        from unittest.mock import patch
        from huaxia.context_client import DifyCircuitOpenError, DifyOutputDecodeError, DifyRunError

        hub = SessionEngineHub(
            engine_mode='dsl',
            llm_enabled=False,
            kafka_bootstrap_servers='',
            start_background_workers=False,
        )
        try:
            def run_case(idx: int, exc: Exception) -> tuple[int, dict]:
                with patch.object(hub, 'parse_message', side_effect=exc):
                    return hub.tester_jobs.submit(
                        {
                            'domain': 'money_market',
                            'session_id': f's-cls-{idx}',
                            'message_id': f'm-cls-{idx}',
                            'raw_text': '你好',
                        },
                        wait=True,
                    )

            def http_err(code: int, dify_code: str = '') -> urllib.error.HTTPError:
                e = urllib.error.HTTPError('http://dify.local/v1/workflows/run', code, 'err', {}, None)
                e.dify_code = dify_code
                return e

            err_with_unknown_attempt = DifyRunError('failed after timeout', run_id='run-u', status='failed')
            err_with_unknown_attempt.attempts = [
                {'attempt': 1, 'server_outcome': 'unknown'},
                {'attempt': 2, 'server_outcome': 'responded'},
            ]

            cases = [
                # 确定性失败 -> failed + 明确安全错误码（不再落 504 PARSE_OUTCOME_UNKNOWN 锁死界面）
                (DifyRunError('CROSS_CONVERSATION_HISTORY', run_id='r1', status='failed'), 502, 'failed', 'DIFY_WORKFLOW_FAILED'),
                (DifyRunError('WORKFLOW_IDENTITY_MISMATCH', run_id='r2', status='failed'), 502, 'failed', 'WORKFLOW_IDENTITY_MISMATCH'),
                (DifyRunError('user stopped', run_id='r3', status='stopped'), 502, 'failed', 'DIFY_WORKFLOW_FAILED'),
                (DifyCircuitOpenError('DIFY_CIRCUIT_OPEN'), 502, 'failed', 'DIFY_CIRCUIT_OPEN'),
                (DifyOutputDecodeError('DIFY_OUTPUTS_JSON_INVALID', 'r4', 'failed'), 502, 'failed', 'DIFY_OUTPUTS_JSON_INVALID'),
                (http_err(400, 'workflow_not_published'), 400, 'failed', 'WORKFLOW_NOT_PUBLISHED'),
                (http_err(500, 'workflow_not_published'), 500, 'failed', 'WORKFLOW_NOT_PUBLISHED'),
                (http_err(401, 'unauthorized'), 401, 'failed', 'UNAUTHORIZED'),
                (http_err(401, 'invalid_api_key'), 401, 'failed', 'INVALID_API_KEY'),
                (http_err(404, 'not_found'), 404, 'failed', 'DIFY_HTTP_404'),
                (http_err(403, 'non_json_error'), 403, 'failed', 'DIFY_HTTP_403'),
                (RuntimeError('TESTER_DIFY_REQUIRED'), 502, 'failed', 'TESTER_DIFY_REQUIRED'),
                (RuntimeError('DIFY_WORKFLOW_STATE_MISMATCH'), 502, 'failed', 'DIFY_WORKFLOW_STATE_MISMATCH'),
                (RuntimeError('MONEY_DEAL_PROOF_INVALID'), 502, 'failed', 'MONEY_DEAL_PROOF_INVALID'),
                (ValueError('bad field'), 422, 'failed', 'PARSE_INPUT_INVALID'),
                (RuntimeError('internal crash details'), 500, 'failed', 'PARSE_FAILED'),
                # 真正结果未知的瞬态/网络/超时错误 -> 保持 504 unknown 防止重复投递
                (err_with_unknown_attempt, 504, 'unknown', 'PARSE_OUTCOME_UNKNOWN'),
                (DifyRunError('503 upstream', run_id='r6'), 504, 'unknown', 'PARSE_OUTCOME_UNKNOWN'),
                (TimeoutError('socket timeout'), 504, 'unknown', 'PARSE_OUTCOME_UNKNOWN'),
                (http_err(429, 'rate_limit_exceeded'), 504, 'unknown', 'PARSE_OUTCOME_UNKNOWN'),
                (http_err(500, ''), 504, 'unknown', 'PARSE_OUTCOME_UNKNOWN'),
            ]
            for idx, (exc, exp_code, exp_status, exp_err) in enumerate(cases, start=1):
                with self.subTest(case=idx, exc=type(exc).__name__, exp_err=exp_err):
                    code, out = run_case(idx, exc)
                    self.assertEqual((code, out['status'], out['error']), (exp_code, exp_status, exp_err))
        finally:
            hub.close()

    def test_tester_ui_pending_parse_recovery_scenarios(self) -> None:
        import json
        import shutil
        import subprocess

        node = shutil.which('node')
        if not node:
            self.skipTest('Node.js unavailable')

        html = (Path(__file__).resolve().parents[1] / 'huaxia' / 'tester_ui.html').read_text(encoding='utf-8')

        def section(start: str, end: str) -> str:
            left = html.index(start)
            return html[left:html.index(end, left)]

        source = '\n'.join((
            section('const playback = {', '};') + '};',
            section('function setBusy(', 'function previewSessionId('),
            section('const pendingKey = ', 'async function runPresetSequential('),
        ))

        harness = r"""
const vm = require('node:vm');
const source = require('node:fs').readFileSync(0, 'utf8');

function makeEnv(fetchImpl, hooks = {}) {
  const store = new Map(), controls = new Map(), alerts = [];
  const css = { add() {}, remove() {}, toggle() {} };
  function element(id) {
    if (!controls.has(id)) controls.set(id, {
      value: '', textContent: '', hidden: true, style: {}, classList: css,
      parentElement: { classList: css }, remove() {}, focus() {}, checked: false,
      dataset: {}
    });
    return controls.get(id);
  }
  element('session-id').value = 's-money';
  element('our-party').value = '华夏资金交易员';
  element('peer-party').value = '股份行资金台';
  element('msg-input').value = '你好';
  let seq = 0;
  const env = {
    URLSearchParams, AbortController, Date, fetch: fetchImpl,
    crypto: { getRandomValues: b => { b.fill((++seq) & 0xff); return b; } },
    document: { getElementById: element, querySelectorAll: () => [] },
    sessionStorage: {
      setItem: (k, v) => store.set(k, v),
      removeItem: k => store.delete(k),
      getItem: k => store.get(k) ?? null,
    },
    setTimeout: (cb, ms) => setTimeout(cb, Math.min(ms, 5)),
    clearTimeout,
    confirm: () => true,
    alert: msg => alerts.push(String(msg)),
    selectComposerRole() {}, appendPendingBubble() {}, checkBackendHealth() {},
    refreshDeliveries() {}, settleLatestTurnBubble() {}, saveCurrentPartyInputs() {},
    messageMetadata: () => ({}),
    currentParties: () => ['华夏资金交易员', '股份行资金台', '', ''],
    capSessionId: async sid => sid || 's-money',
    switchDomain(dom) { env.currentDomain = dom; },
    activateDomain(dom) { env.currentDomain = dom; },
    renderTurnResult(t) { if (hooks.renderThrow) throw new Error('simulated render bug'); hooks.rendered?.push(t); },
    loadSessionHistory: async () => { env.loadedSessionKey = `${env.currentDomain}::${element('session-id').value}`; return true; },
    selectTurnInPlace() {}, selectedTurnIdx: -1,
    domainPartyState: {}, isBusy: false, sessionTurns: [],
    currentDomain: 'money_market', loadedSessionKey: 'money_market::s-money', loadSeq: 0,
  };
  const api = vm.runInNewContext(source + `
    playback.stepDelayMs = 0;
    ({
      play: playMessagesSequentially,
      send: sendChatMessage,
      recheck: recheckParse,
      release: releaseParse,
      remember: rememberParse,
      guard: pendingGuard,
      setDomain(d) { currentDomain = d; },
      get pending() { return pendingParse; },
      get busy() { return isBusy; },
      get running() { return playback.running; },
    })
  `, env);
  return { env, api, store, controls, alerts, element };
}

(async () => {
  const results = {};

  // 场景1：演示流 202 后收到确定性失败（DIFY_WORKFLOW_FAILED / WORKFLOW_NOT_PUBLISHED / TESTER_DIFY_REQUIRED / DIFY_CIRCUIT_OPEN / PARSE_INPUT_INVALID）-> 立即清除 pendingParse，再次点击直接成功
  for (const [code, errCode] of [
    [502, 'DIFY_WORKFLOW_FAILED'],
    [400, 'WORKFLOW_NOT_PUBLISHED'],
    [502, 'TESTER_DIFY_REQUIRED'],
    [502, 'DIFY_CIRCUIT_OPEN'],
    [422, 'PARSE_INPUT_INVALID'],
  ]) {
    let failFirst = true, posts = 0, rendered = [];
    let lastTicket = null;
    const ctx = makeEnv(async (url, opts = {}) => {
      if (url === '/api/sessions/reset') return { status: 200, json: async () => ({ reset: true }) };
      if (url.startsWith('/api/messages/parse?async=1')) {
        posts++;
        const b = JSON.parse(opts.body);
        lastTicket = { domain: b.domain, session_id: b.session_id, message_id: b.message_id };
        return { status: 202, json: async () => ({ ...lastTicket, status: 'queued', stage: 'dify' }) };
      }
      if (url.startsWith('/api/messages/parse/status')) {
        if (failFirst) {
          failFirst = false;
          return { status: code, json: async () => ({ ...lastTicket, status: 'failed', stage: 'dify', error: errCode }) };
        }
        return {
          status: 200,
          json: async () => ({
            status: 'succeeded',
            turn: { ...lastTicket, turn_no: 1, ui_view: { elapsed_ms: 1 }, execution_engine: 'dsl', message: { message_id: lastTicket.message_id } },
          }),
        };
      }
      return { status: 200, json: async () => ({}) };
    }, { rendered });
    await ctx.api.play([{ role: '我方', session_id: 's-money', raw_text: '出隔夜1000万' }], { domain: 'money_market', resetBefore: true });
    const afterFail = { pending: ctx.api.pending, stored: ctx.store.size, alert: ctx.alerts[ctx.alerts.length - 1] };
    await ctx.api.play([{ role: '我方', session_id: 's-money', raw_text: '出隔夜1000万' }], { domain: 'money_market', resetBefore: true });
    results['demo_' + errCode] = {
      clearedAfterFail: afterFail.pending === null && afterFail.stored === 0,
      showedExactCode: afterFail.alert.includes(errCode),
      recoveredOnRetry: posts === 2 && rendered.length === 1 && ctx.api.pending === null,
    };
  }

  // 场景2：POST 返回 500（无 status=failed）随后 /status 返回 404 PARSE_TASK_NOT_FOUND -> 立即清锁，不卡死8次
  {
    let polls = 0;
    const ctx = makeEnv(async (url) => {
      if (url.startsWith('/api/messages/parse?async=1')) return { status: 500, json: async () => ({ error: 'INTERNAL' }) };
      if (url.startsWith('/api/messages/parse/status')) { polls++; return { status: 404, json: async () => ({ error: 'PARSE_TASK_NOT_FOUND' }) }; }
      return { status: 200, json: async () => ({}) };
    });
    await ctx.api.send('received');
    results.not_found_unlocks = {
      polls, pendingNull: ctx.api.pending === null, storedZero: ctx.store.size === 0,
      alertHasNotFound: ctx.alerts[0].includes('PARSE_TASK_NOT_FOUND'),
    };
  }

  // 场景3：recheckParse() 回查遇到 404 PARSE_TASK_NOT_FOUND 或 422 坏票据 -> 立即解除锁定
  for (const [label, statusCode, body] of [
    ['recheck_404', 404, { error: 'PARSE_TASK_NOT_FOUND' }],
    ['recheck_422', 422, { error: 'PARSE_ID_REQUIRED' }],
  ]) {
    const ctx = makeEnv(async (url) => {
      if (url.startsWith('/api/messages/parse/status')) return { status: statusCode, json: async () => body };
      return { status: 200, json: async () => ({}) };
    });
    ctx.api.remember({ domain: 'money_market', session_id: 's-money', message_id: 'web-' + 'a'.repeat(32) });
    await ctx.api.recheck();
    results[label] = { pendingNull: ctx.api.pending === null, storedZero: ctx.store.size === 0 };
  }

  // 场景4：跨域隔离——现券处于 504 PARSE_OUTCOME_UNKNOWN 待回查时，切到资金解析仍可正常跑演示流与手动发送；现券本域仍受保护
  {
    let rendered = [];
    const ctx = makeEnv(async (url, opts = {}) => {
      if (url === '/api/sessions/reset') return { status: 200, json: async () => ({ reset: true }) };
      if (url.startsWith('/api/messages/parse?async=1')) {
        const b = JSON.parse(opts.body);
        return {
          status: 200,
          json: async () => ({
            status: 'succeeded',
            turn: { domain: b.domain, session_id: b.session_id, turn_no: 1, ui_view: { elapsed_ms: 1 }, execution_engine: 'dsl', message: { message_id: b.message_id } },
          }),
        };
      }
      return { status: 200, json: async () => ({}) };
    }, { rendered });
    ctx.api.remember({ domain: 'spot_bond', session_id: 's-spot', message_id: 'web-' + 'b'.repeat(32) });
    ctx.api.setDomain('spot_bond');
    const spotBlocked = ctx.api.guard('spot_bond');
    ctx.api.setDomain('money_market');
    const moneyBlocked = ctx.api.guard('money_market');
    ctx.element('msg-input').value = '你好';
    await ctx.api.send('received');
    results.cross_domain = { spotBlocked, moneyBlocked, moneySucceeded: rendered.length === 1 && ctx.api.pending === null };
  }

  // 场景5：点击红按钮“已核对，解除等待”后再次点击资金演示流与手动发送“你好”（含先遇确定性失败、再恢复）-> 绝不反复锁死
  {
    let stage = 0, rendered = [];
    let lastTicket = null;
    const ctx = makeEnv(async (url, opts = {}) => {
      if (url === '/api/sessions/reset') return { status: 200, json: async () => ({ reset: true }) };
      if (url.startsWith('/api/messages/parse?async=1')) {
        stage++;
        const b = JSON.parse(opts.body);
        lastTicket = { domain: b.domain, session_id: b.session_id, message_id: b.message_id };
        if (stage === 1) return { status: 504, json: async () => ({ ...lastTicket, status: 'unknown', error: 'PARSE_OUTCOME_UNKNOWN' }) };
        if (stage === 2) return { status: 202, json: async () => ({ ...lastTicket, status: 'queued', stage: 'dify' }) };
        return {
          status: 200,
          json: async () => ({
            status: 'succeeded',
            turn: { ...lastTicket, turn_no: rendered.length + 1, ui_view: { elapsed_ms: 1 }, execution_engine: 'dsl', message: { message_id: lastTicket.message_id } },
          }),
        };
      }
      if (url.startsWith('/api/messages/parse/status')) {
        return { status: 502, json: async () => ({ ...lastTicket, status: 'failed', stage: 'dify', error: 'DIFY_WORKFLOW_FAILED' }) };
      }
      return { status: 200, json: async () => ({}) };
    }, { rendered });
    await ctx.api.send('received'); // 第1次 -> 504 PARSE_OUTCOME_UNKNOWN 锁住
    const lockedFirst = ctx.api.pending !== null;
    ctx.api.release(); // 点击红按钮解除等待
    const clearedByRelease = ctx.api.pending === null && ctx.store.size === 0;
    await ctx.api.play([{ role: '我方', session_id: 's-money', raw_text: '借隔夜1000万' }], { domain: 'money_market', resetBefore: true }); // 第2次遇 DIFY_WORKFLOW_FAILED
    const stillUnlockedAfterDefFail = ctx.api.pending === null && ctx.store.size === 0;
    ctx.element('msg-input').value = '你好';
    await ctx.api.send('received'); // 第3次手动发送“你好”直接成功
    results.release_and_retry = {
      lockedFirst, clearedByRelease, stillUnlockedAfterDefFail,
      manualAfterReleaseOk: rendered.length === 1 && ctx.api.pending === null,
    };
  }

  // 场景6：后端返回 200 OK 后 renderTurnResult 抛出前端渲染异常 -> displayParsedTurn 已提前清锁，不会永久锁死页面
  {
    const ctx = makeEnv(async (url, opts = {}) => {
      if (url.startsWith('/api/messages/parse?async=1')) {
        const b = JSON.parse(opts.body);
        return {
          status: 200,
          json: async () => ({
            status: 'succeeded',
            turn: { domain: b.domain, session_id: b.session_id, turn_no: 1, ui_view: { elapsed_ms: 1 }, execution_engine: 'dsl', message: { message_id: b.message_id } },
          }),
        };
      }
      return { status: 200, json: async () => ({}) };
    }, { renderThrow: true });
    ctx.element('msg-input').value = '你好';
    await ctx.api.send('received');
    results.render_throw_unlocks = {
      pendingNull: ctx.api.pending === null,
      storedZero: ctx.store.size === 0,
      alertSawRenderErr: ctx.alerts.some(a => a.includes('simulated render bug')),
    };
  }

  process.stdout.write(JSON.stringify(results));
})().catch(e => { console.error(e); process.exitCode = 2; });
"""
        run = subprocess.run(
            [node, '-e', harness],
            input=source,
            text=True,
            capture_output=True,
            timeout=30,
            check=False,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        res = json.loads(run.stdout)
        for err_code in (
            'DIFY_WORKFLOW_FAILED',
            'WORKFLOW_NOT_PUBLISHED',
            'TESTER_DIFY_REQUIRED',
            'DIFY_CIRCUIT_OPEN',
            'PARSE_INPUT_INVALID',
        ):
            r = res['demo_' + err_code]
            self.assertTrue(r['clearedAfterFail'], (err_code, r))
            self.assertTrue(r['showedExactCode'], (err_code, r))
            self.assertTrue(r['recoveredOnRetry'], (err_code, r))
        self.assertEqual(res['not_found_unlocks']['polls'], 1)
        self.assertTrue(res['not_found_unlocks']['pendingNull'])
        self.assertTrue(res['not_found_unlocks']['storedZero'])
        self.assertTrue(res['not_found_unlocks']['alertHasNotFound'])
        self.assertTrue(res['recheck_404']['pendingNull'] and res['recheck_404']['storedZero'])
        self.assertTrue(res['recheck_422']['pendingNull'] and res['recheck_422']['storedZero'])
        self.assertTrue(res['cross_domain']['spotBlocked'])
        self.assertFalse(res['cross_domain']['moneyBlocked'])
        self.assertTrue(res['cross_domain']['moneySucceeded'])
        self.assertTrue(all(res['release_and_retry'].values()), res['release_and_retry'])
        self.assertTrue(all(res['render_throw_unlocks'].values()), res['render_throw_unlocks'])

    def test_tester_ui_chromium_spot_then_money_and_batch_tasks_e2e(self) -> None:
        import json
        import os
        import re
        import shutil
        import subprocess
        import threading
        import urllib.request
        from huaxia.context_client import DifyRunError
        from huaxia.msg_receiver_service import (
            MsgReceiverHTTPServer,
            build_preset_catalog,
            make_receiver_handler,
        )
        from huaxia.msg_tester_web import (
            MockDownstreamStore,
            ReceiverGatewayClient,
            TesterWebHTTPServer,
            make_tester_handler,
        )

        chromium = os.getenv('HUAXIA_TEST_CHROMIUM') or shutil.which('chromium') or shutil.which('google-chrome')
        if not chromium:
            self.skipTest('Set HUAXIA_TEST_CHROMIUM or provide Chromium on PATH')

        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / 'tester_e2e.sqlite3'
            store = persistence.UnifiedRelationalStore.from_sqlite(db_path)
            hub = SessionEngineHub(
                engine_mode='dsl',
                llm_enabled=False,
                db_store=store,
                kafka_bootstrap_servers='',
                start_background_workers=False,
            )
            orig_parse = hub.parse_message
            fault_counts = {'dify_fail': 0, 'timeout': 0}

            def scripted_parse(payload, **kwargs):
                txt = str(payload.get('raw_text') or '')
                if txt == '__FAULT_DIFY_FAIL__':
                    fault_counts['dify_fail'] += 1
                    raise DifyRunError('SANDBOX_FAIL', run_id='run-e2e-fail', status='failed')
                if txt == '__FAULT_TIMEOUT__':
                    fault_counts['timeout'] += 1
                    raise TimeoutError('simulated timeout')
                return orig_parse(payload, **kwargs)

            hub.parse_message = scripted_parse
            rec_srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, tester_private=True))
            rec_port = rec_srv.server_address[1]
            rec_thread = threading.Thread(target=rec_srv.serve_forever, daemon=True)
            rec_thread.start()
            gateway = ReceiverGatewayClient(f'http://127.0.0.1:{rec_port}', timeout=15)
            catalog = build_preset_catalog()
            presets = {p['preset_id']: (p['domain'], p['messages']) for p in catalog}
            web_handler = make_tester_handler(
                gateway,
                MockDownstreamStore(),
                presets,
                preset_catalog=catalog,
                web_config={'default_domain': 'spot_bond', 'demo_step_delay_ms': 0},
            )
            web_srv = TesterWebHTTPServer(('127.0.0.1', 0), web_handler)
            web_port = web_srv.server_address[1]
            web_thread = threading.Thread(target=web_srv.serve_forever, daemon=True)
            web_thread.start()
            try:
                # 验证 18182 /api/batch/tasks 路由返回 200 JSON（无旧版 R2 404 找不到批次报错）
                with urllib.request.urlopen(f'http://127.0.0.1:{web_port}/api/batch/tasks', timeout=5) as resp:
                    self.assertEqual(resp.status, 200)
                    tasks_body = json.loads(resp.read().decode('utf-8'))
                    self.assertIn('tasks', tasks_body)

                # 在真实 Chromium 中依次跑现券演示流 -> 切资金解析 -> 跑资金演示流 -> 手动发“你好” -> 注入现券待回查票据再发资金“好的”
                # -> 真实触发 DifyRunError(status=failed) 不锁死 -> 真实触发 504 超时后点击红按钮“已核对，解除等待” -> 再次发送与跑演示流成功
                page_html = urllib.request.urlopen(f'http://127.0.0.1:{web_port}/', timeout=5).read().decode('utf-8')
                e2e_js = r"""
(async () => {
  const alerts = [];
  window.alert = msg => alerts.push(String(msg));
  window.confirm = () => true;
  const waitUntil = async (fn, ms = 15000) => {
    const t0 = Date.now();
    while (Date.now() - t0 < ms) {
      if (fn()) return true;
      await new Promise(r => setTimeout(r, 40));
    }
    return false;
  };
  await bootstrapApp();
  await waitUntil(() => Array.isArray(presetCatalog) && presetCatalog.length >= 2);
  playback.stepDelayMs = 0;
  const spotPreset = presetCatalog.find(p => p.domain === 'spot_bond');
  const moneyPreset = presetCatalog.find(p => p.domain === 'money_market');
  await runPresetSequential(spotPreset.preset_id);
  const spotTurns = sessionTurns.length;
  switchDomain('money_market');
  await waitUntil(() => currentDomain === 'money_market' && !isBusy);
  await runPresetSequential(moneyPreset.preset_id);
  const moneyPresetTurns = sessionTurns.length;
  document.getElementById('msg-input').value = '你好';
  await sendChatMessage('received');
  const afterManualHi = sessionTurns.length;
  // 模拟现券遗留待回查标记，验证资金页仍可正常手动发送且不被跨域锁死
  rememberParse({ domain: 'spot_bond', session_id: 's-stale', message_id: 'web-' + 'c'.repeat(32) });
  document.getElementById('msg-input').value = '好的';
  await sendChatMessage('sent');
  const afterCrossDomainSend = sessionTurns.length;
  const cleanAlerts = alerts.slice();
  // 真实 18181 返回 DifyRunError(status='failed') -> 502 DIFY_WORKFLOW_FAILED，演示流和手动发送均不锁死
  await playMessagesSequentially(
    [{ role: '我方', session_id: document.getElementById('session-id').value, raw_text: '__FAULT_DIFY_FAIL__' }],
    { domain: 'money_market', resetBefore: false }
  );
  const afterDifyFail = {
    pending: pendingParse,
    releaseBtnHidden: document.getElementById('btn-parse-release').hidden,
    lastAlert: alerts[alerts.length - 1] || '',
  };
  // 真实 18181 超时返回 504 PARSE_OUTCOME_UNKNOWN -> 红按钮显示 -> 点击红按钮“已核对，解除等待” -> 立即恢复可发送与可跑演示流
  document.getElementById('msg-input').value = '__FAULT_TIMEOUT__';
  await sendChatMessage('received');
  const lockedState = {
    hasPending: Boolean(pendingParse),
    releaseBtnVisible: !document.getElementById('btn-parse-release').hidden,
  };
  document.getElementById('btn-parse-release').click();
  const releasedState = {
    pending: pendingParse,
    releaseBtnHidden: document.getElementById('btn-parse-release').hidden,
  };
  document.getElementById('msg-input').value = '你好';
  await sendChatMessage('received');
  const afterReleaseSend = sessionTurns.length;
  await runPresetSequential(moneyPreset.preset_id);
  const afterReleasePreset = sessionTurns.length;
  const pre = document.createElement('pre');
  pre.id = 'e2e-verdict';
  pre.textContent = JSON.stringify({
    spotTurns, moneyPresetTurns, afterManualHi, afterCrossDomainSend,
    cleanAlerts, afterDifyFail, lockedState, releasedState,
    afterReleaseSend, afterReleasePreset, pending: pendingParse,
  });
  document.body.appendChild(pre);
})();
"""
                proxy_path = Path(tmp) / 'e2e.html'
                base_tag = f'<base href="http://127.0.0.1:{web_port}/">'
                patched_html = page_html.replace('<head>', '<head>' + base_tag, 1).replace(
                    '    bootstrapApp();', e2e_js
                )
                proxy_path.write_text(patched_html, encoding='utf-8')
                run = subprocess.run(
                    [
                        str(chromium),
                        '--headless',
                        '--disable-gpu',
                        '--disable-web-security',
                        '--allow-file-access-from-files',
                        '--disable-background-networking',
                        '--disable-dev-shm-usage',
                        '--virtual-time-budget=120000',
                        '--dump-dom',
                        f'--user-data-dir={Path(tmp) / "profile"}',
                        proxy_path.as_uri(),
                    ],
                    timeout=60,
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(run.returncode, 0, run.stderr.decode('utf-8', 'replace'))
                m = re.search(rb'<pre id="e2e-verdict">([^<]+)</pre>', run.stdout)
                self.assertIsNotNone(m, run.stderr.decode('utf-8', 'replace')[-1000:])
                verdict = json.loads(m[1].decode('utf-8'))
                self.assertEqual(verdict['cleanAlerts'], [], verdict)
                self.assertIsNone(verdict['pending'], verdict)
                self.assertGreaterEqual(verdict['spotTurns'], 2, verdict)
                self.assertGreaterEqual(verdict['moneyPresetTurns'], 2, verdict)
                self.assertEqual(verdict['afterManualHi'], verdict['moneyPresetTurns'] + 1, verdict)
                self.assertEqual(verdict['afterCrossDomainSend'], verdict['afterManualHi'] + 1, verdict)
                self.assertEqual(fault_counts, {'dify_fail': 1, 'timeout': 1})
                self.assertIsNone(verdict['afterDifyFail']['pending'], verdict)
                self.assertTrue(verdict['afterDifyFail']['releaseBtnHidden'], verdict)
                self.assertIn('DIFY_WORKFLOW_FAILED', verdict['afterDifyFail']['lastAlert'])
                self.assertTrue(verdict['lockedState']['hasPending'], verdict)
                self.assertTrue(verdict['lockedState']['releaseBtnVisible'], verdict)
                self.assertIsNone(verdict['releasedState']['pending'], verdict)
                self.assertTrue(verdict['releasedState']['releaseBtnHidden'], verdict)
                self.assertEqual(verdict['afterReleaseSend'], verdict['afterCrossDomainSend'] + 1, verdict)
                self.assertEqual(verdict['afterReleasePreset'], verdict['moneyPresetTurns'], verdict)
            finally:
                web_srv.shutdown()
                web_srv.server_close()
                rec_srv.shutdown()
                rec_srv.server_close()
                hub.close()


if __name__ == '__main__':
    unittest.main()
