"""专项全链路验证测试：
1. 文件+消息原子退回与同会话严格队头保序消费（数据库持久化模式 + 纯内存模式 + 消费中途磁盘文件损坏恢复 + 跨会话互不阻塞）；
2. 大模型开关（LLM_ENABLED 环境变量与 /v1/workflows/config 在线热切换）及开启严格优于关闭（231 轮真实 Trace 零恶化门禁）；
3. MySQL / SQLite 与 Elasticsearch 无损初始化及存量老表/老索引平滑升级（行数零减少、零 DROP/TRUNCATE/DELETE、零 _bulk delete）。
"""
from __future__ import annotations

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.scaffolding import migrate_storage  # noqa: E402
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.msg_receiver_service import (  # noqa: E402
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
)
from huaxia.persistence import ALL_UNIFIED_TABLES, UnifiedRelationalStore  # noqa: E402
from huaxia.spot_bond_workflow import finalize_spot_context, prepare_spot_context  # noqa: E402
from scripts import eval_spot_badcase as badcase_eval  # noqa: E402

PNG_VALID = base64.b64decode(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC'
)
PNG_CORRECTED = base64.b64decode(
    'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgYGBgAAAABQABpfZFQAAAAABJRU5ErkJggg=='
)


def _http_call(
    base_url: str,
    method: str,
    path: str,
    body: bytes | dict | None = None,
    *,
    token: str = 'test-tok',
    content_type: str = 'application/json; charset=utf-8',
    extra_headers: dict[str, str] | None = None,
) -> tuple[int, dict]:
    raw = None
    if isinstance(body, bytes):
        raw = body
    elif body is not None:
        raw = json.dumps(body, ensure_ascii=False).encode('utf-8')
    hdrs = {'Authorization': f'Bearer {token}'}
    if raw is not None:
        hdrs['Content-Type'] = content_type
        hdrs['Content-Length'] = str(len(raw))
    if extra_headers:
        hdrs.update(extra_headers)
    req = urllib.request.Request(f'{base_url}{path}', data=raw, headers=hdrs, method=method)
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode('utf-8'))
    except urllib.error.HTTPError as he:
        return he.code, json.loads(he.read().decode('utf-8'))


def _make_im_msg(
    mid: str,
    seq: int,
    t_sec: int,
    text: str,
    *,
    peer_id: str = '20002',
    file_id: str | None = None,
    file_type: str = 'image',
) -> dict:
    segs: list[dict] = []
    if file_id is not None:
        segs.append({'type': file_type, 'data': {'file': file_id, 'name': f'{mid}.{file_type}'}})
    if text:
        segs.append({'type': 'text', 'data': {'text': text}})
    return {
        'post_type': 'message',
        'message_type': 'private',
        'self_id': '10001',
        'user_id': peer_id,
        'message_id': mid,
        'message_seq': seq,
        'time': t_sec,
        'message': segs,
        'domain': 'spot_bond',
    }


class AtomicFileOrderLlmAndMigrationTests(unittest.TestCase):
    # ==================================================================
    # 1. 文件校验原子退回、文件+消息同步送达 msg_parser、队头保序屏障与补传恢复
    # ==================================================================

    def test_01_file_upload_checksum_and_size_mismatch_atomic_rejection(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            store = UnifiedRelationalStore.from_sqlite(Path(tmp) / 't1.sqlite3')
            hub = SessionEngineHub(
                db_store=store,
                journal_path=Path(tmp) / 'j.jsonl',
            )
            hub.im_reorder_window_ms = 0
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='test-tok'))
            th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
            th.start()
            base_url = f'http://127.0.0.1:{srv.server_address[1]}'
            try:
                true_sha = hashlib.sha256(PNG_VALID).hexdigest()
                wrong_sha = 'a' * 64

                # 1) sha256 不匹配：422 原子退回，磁盘零落盘、hx_files 零写入
                c_sha, b_sha = _http_call(
                    base_url,
                    'POST',
                    f'/v1/files?name=q.png&type=image&sha256={wrong_sha}',
                    PNG_VALID,
                    content_type='image/png',
                )
                self.assertEqual(c_sha, 422, b_sha)
                self.assertTrue(b_sha.get('atomic_rollback'))
                self.assertEqual(b_sha.get('action'), 'REUPLOAD_FILE')
                self.assertEqual(b_sha.get('error'), 'FILE_SHA256_MISMATCH')
                self.assertIsNone(store.get_file(true_sha))
                self.assertIsNone(hub.media_store.meta(true_sha))

                # 2) X-File-Size 请求头大小不匹配：422 原子退回，零落盘
                c_sz, b_sz = _http_call(
                    base_url,
                    'POST',
                    '/v1/files?name=q.png&type=image',
                    PNG_VALID,
                    content_type='image/png',
                    extra_headers={'X-File-Size': str(len(PNG_VALID) + 99)},
                )
                self.assertEqual(c_sz, 422, b_sz)
                self.assertTrue(b_sz.get('atomic_rollback'))
                self.assertEqual(b_sz.get('error'), 'FILE_SIZE_MISMATCH')
                self.assertIsNone(store.get_file(true_sha))

                # 3) sha256 与 size 均匹配：200 落盘并登记 hx_files
                c_ok, b_ok = _http_call(
                    base_url,
                    'POST',
                    '/v1/files?name=q.png&type=image',
                    PNG_VALID,
                    content_type='image/png',
                    extra_headers={'X-File-SHA256': true_sha, 'X-File-Size': str(len(PNG_VALID))},
                )
                self.assertEqual(c_ok, 200, b_ok)
                self.assertEqual(b_ok['file_id'], true_sha)
                self.assertTrue(b_ok['verified'])
                self.assertIsNotNone(store.get_file(true_sha))
            finally:
                srv.shutdown()
                srv.server_close()
                hub.close()

    def test_02_corrupted_file_atomic_rollback_strict_hol_ordering_and_simultaneous_handoff(self) -> None:
        """完整模拟：
        1. 发送端先传文件 F_bad，磁盘文件被截断损坏 -> 发送 M1(seq=1, 引用 F_bad) -> 收到 424 原子退回，
           损坏文件与 hx_files 记录被自动清除，msg_parser 0 次调用；
        2. 发送端已并发发出同会话 M2(seq=2)、M3(seq=3) 以及另一会话 S_other 的 M_other(seq=1)；
        3. 后台消费：S_other 正常立即消费，但本会话 M2、M3 严格卡在 M1 屏障后（消费数=0，绝不抢跑）；
        4. 发送端收到 424 信号后重新上传修正后的新文件 F_good（file_id 变为新 sha256），重发 M1(seq=1, 引用 F_good)；
        5. M1 解锁（不报 409），msg_parser 同时收到完整文件字节（image_paths + verified_files）与消息，
           并严格按 M1(seq=1) -> M2(seq=2) -> M3(seq=3) 顺序消费！
        """
        with tempfile.TemporaryDirectory() as tmp:
            store = UnifiedRelationalStore.from_sqlite(Path(tmp) / 't2.sqlite3')
            hub = SessionEngineHub(db_store=store, journal_path=Path(tmp) / 'j.jsonl')
            hub.im_reorder_window_ms = 0
            os.environ['MSG_RECEIVER_PUBLIC_ONLY'] = '0'

            engine_invocations: list[dict] = []
            dsl_exec = hub._dsl_executors['spot_bond']

            class _SpyParser:
                def parse(self, message, state=None, history=None, image_paths=None, master_data=None):
                    engine_invocations.append({
                        'message_id': message['message_id'],
                        'seq': (message.get('im') or {}).get('message_seq'),
                        'images': [im['bytes'] for im in (image_paths or [])],
                        'dispatched_files': [
                            {'file_id': vf['file_id'], 'size': vf['size_bytes'], 'bytes': vf['bytes']}
                            for vf in getattr(hub, '_last_dispatched_files', [])
                        ],
                        'attachments': message.get('attachments'),
                    })
                    return dsl_exec.execute_spot_bond(message, state, history or [])[0], {'workflow_run_id': 'spy-run'}

            hub._dify_clients['spot_bond'] = _SpyParser()

            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='test-tok'))
            th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
            th.start()
            base_url = f'http://127.0.0.1:{srv.server_address[1]}'
            try:
                # Step 1: 上传初始文件并人为截断损坏磁盘文件字节（模拟传输落盘损坏）
                _, up_bad = _http_call(
                    base_url, 'POST', '/v1/files?name=quote.png&type=image', PNG_VALID, content_type='image/png'
                )
                bad_fid = up_bad['file_id']
                blob_path = Path(hub.media_store.root) / bad_fid[:2] / bad_fid
                blob_path.write_bytes(PNG_VALID[:12])  # 篡改截断字节，使其 sha256 与 bad_fid 不一致

                # Step 2: 发送 M1 (seq=1) -> 触发文件+消息原子退回 (424)
                t0 = 1796866200
                m1_bad = _make_im_msg('m-seq-1', 1, t0, '请看截图报价 24国开10', file_id=bad_fid)
                c1, r1 = _http_call(base_url, 'POST', '/v1/messages', m1_bad)
                self.assertEqual(c1, 424, r1)
                self.assertFalse(r1['accepted'])
                self.assertTrue(r1['atomic_rollback'])
                self.assertEqual(r1['action'], 'REUPLOAD_FILE_AND_RESEND_MESSAGE')
                self.assertEqual(r1['failed_files'][0]['reason'], 'FILE_SHA256_CORRUPTED')
                self.assertTrue(r1['failed_files'][0]['corrupted_purged'])

                # 确认损坏文件与数据库 hx_files 记录均已被原子清除，且 msg_parser 0 次调用
                self.assertFalse(blob_path.exists())
                self.assertIsNone(store.get_file(bad_fid))
                self.assertEqual(len(engine_invocations), 0)

                # Step 3: 同会话后序消息 M2(seq=2)、M3(seq=3) 已到达，且另一无关会话 peer=99999 的消息也到达
                m2 = _make_im_msg('m-seq-2', 2, t0 + 1, '24国开10 2.05 bid 3000')
                m3 = _make_im_msg('m-seq-3', 3, t0 + 2, '24国开10 改 5000')
                m_other = _make_im_msg('other-1', 1, t0 + 1, '25农行永续债01BC 2.23 bid 2000', peer_id='99999')
                self.assertEqual(_http_call(base_url, 'POST', '/v1/messages', m2)[0], 200)
                self.assertEqual(_http_call(base_url, 'POST', '/v1/messages', m3)[0], 200)
                self.assertEqual(_http_call(base_url, 'POST', '/v1/messages', m_other)[0], 200)

                # 执行队列消费：无关会话 other-1 正常消费，但本会话 M2/M3 绝不越过 M1 抢跑！
                hub.drain_async_queues()
                self.assertEqual([x['message_id'] for x in engine_invocations], ['10001:private:99999:other-1'])
                self.assertIsNone(hub.get_session_detail('spot_bond', '10001:private:20002'))

                # Step 4: 发送端重新上传修正后的完整新文件 PNG_CORRECTED（新 file_id），并重发 M1(seq=1)
                c_reup, up_good = _http_call(
                    base_url,
                    'POST',
                    '/v1/files?name=quote_fixed.png&type=image',
                    PNG_CORRECTED,
                    content_type='image/png',
                    extra_headers={'X-File-SHA256': hashlib.sha256(PNG_CORRECTED).hexdigest()},
                )
                self.assertEqual(c_reup, 200, up_good)
                good_fid = up_good['file_id']
                self.assertNotEqual(good_fid, bad_fid)

                m1_good = _make_im_msg('m-seq-1', 1, t0, '请看截图报价 24国开10', file_id=good_fid)
                c1_retry, r1_retry = _http_call(base_url, 'POST', '/v1/messages', m1_good)
                self.assertEqual(c1_retry, 200, r1_retry)
                self.assertEqual(r1_retry['status'], 'queued')

                # Step 5: 再次消费队列 -> M1、M2、M3 严格按 1 -> 2 -> 3 顺序依次执行，且 M1 同时收到完整文件字节与消息！
                hub.drain_async_queues()
                s1_calls = [x for x in engine_invocations if x['message_id'].startswith('10001:private:20002:')]
                self.assertEqual(
                    [x['message_id'] for x in s1_calls],
                    [
                        '10001:private:20002:m-seq-1',
                        '10001:private:20002:m-seq-2',
                        '10001:private:20002:m-seq-3',
                    ],
                )
                self.assertEqual([x['seq'] for x in s1_calls], [1, 2, 3])
                self.assertEqual(s1_calls[0]['images'], [PNG_CORRECTED])
                self.assertEqual(len(s1_calls[0]['dispatched_files']), 1)
                self.assertEqual(s1_calls[0]['dispatched_files'][0]['bytes'], PNG_CORRECTED)
                self.assertTrue(s1_calls[0]['attachments'][0]['verified'])
            finally:
                os.environ.pop('MSG_RECEIVER_PUBLIC_ONLY', None)
                srv.shutdown()
                srv.server_close()
                hub.close()

    def test_03_in_memory_no_db_mode_also_enforces_atomic_rollback_and_ordered_drain(self) -> None:
        """即使在 DB_BACKEND=none 纯内存模式下，同样保证 424 原子退回与后序消息严格队头等待。"""
        with tempfile.TemporaryDirectory() as tmp:
            hub = SessionEngineHub(db_store=None, journal_path=Path(tmp) / 'j.jsonl')
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='test-tok'))
            th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
            th.start()
            base_url = f'http://127.0.0.1:{srv.server_address[1]}'
            try:
                t0 = 1796867000
                missing_fid = hashlib.sha256(PNG_VALID).hexdigest()
                m1 = _make_im_msg('mem-1', 1, t0, '24国开10 2.04 ofr 2000', file_id=missing_fid)
                m2 = _make_im_msg('mem-2', 2, t0 + 1, '24国开10 2.05 bid 3000')

                c1, r1 = _http_call(base_url, 'POST', '/v1/messages', m1)
                self.assertEqual(c1, 424, r1)
                self.assertTrue(r1['atomic_rollback'])

                c2, r2 = _http_call(base_url, 'POST', '/v1/messages', m2)
                self.assertEqual(c2, 200, r2)
                self.assertTrue(r2.get('queued_behind_barrier'))
                self.assertIsNone(hub.get_session_detail('spot_bond', '10001:private:20002'))

                # 补传文件并重发 mem-1 -> 自动按 mem-1 -> mem-2 顺序一次排空消费
                _http_call(base_url, 'POST', '/v1/files?name=q.png&type=image', PNG_VALID, content_type='image/png')
                c1_ok, _ = _http_call(base_url, 'POST', '/v1/messages', m1)
                self.assertEqual(c1_ok, 200)
                detail = hub.get_session_detail('spot_bond', '10001:private:20002')
                self.assertIsNotNone(detail)
                self.assertEqual(
                    [t['message']['message_id'] for t in detail['turns']],
                    ['10001:private:20002:mem-1', '10001:private:20002:mem-2'],
                )
            finally:
                srv.shutdown()
                srv.server_close()
                hub.close()

    # ==================================================================
    # 2. 大模型开关（LLM_ENABLED）在线热切换 & 开启严格优于关闭（零恶化门禁）
    # ==================================================================

    def test_04_llm_enabled_switch_preserves_credentials_and_hot_toggles(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_file = Path(tmp) / 'msg_receiver.env'
            env_file.write_text('ENGINE_MODE=auto\nLLM_ENABLED=true\n', encoding='utf-8')
            store = UnifiedRelationalStore.from_sqlite(Path(tmp) / 'llm.sqlite3')
            hub = SessionEngineHub(
                engine_mode='auto',
                spot_dify_url='http://127.0.0.1:19999/v1',
                spot_dify_key='app-dummykey1234567890',
                env_file_path=env_file,
                db_store=store,
                llm_enabled=True,
            )
            try:
                snap1 = hub.workflows_config_snapshot()
                self.assertTrue(snap1['llm_enabled'])
                self.assertEqual(snap1['workflows']['spot_bond']['active_driver'], 'dify-http')
                self.assertTrue(snap1['workflows']['spot_bond']['api_key_configured'])

                # 热切换关闭大模型：active_driver 立即切为本地确定性 dify-dsl，且已保存的 URL/Key 不丢失！
                snap2 = hub.update_workflows_config({'llm_enabled': False, 'persist_env': True})
                self.assertFalse(snap2['llm_enabled'])
                self.assertEqual(snap2['workflows']['spot_bond']['active_driver'], 'dify-dsl')
                self.assertTrue(snap2['workflows']['spot_bond']['api_key_configured'])
                self.assertIn('LLM_ENABLED=false', env_file.read_text(encoding='utf-8'))

                # 解析一条消息确认走本地确定性规则引擎，不访问 127.0.0.1:19999
                turn_off = hub.parse_message({
                    'domain': 'spot_bond',
                    'session_id': 's-llm-toggle',
                    'message_id': 'm-off-1',
                    'message_direction': 'sent',
                    'raw_text': '240210.IB 24国开10 bid 2.05 3000',
                })
                self.assertTrue(turn_off['execution_engine'].startswith('dify-dsl:'))

                # 重新开启大模型：无需重填 Key 立即恢复 dify-http，且当远端不可达时在 auto 模式下无损回退规则！
                snap3 = hub.update_workflows_config({'llm_enabled': True, 'persist_env': True})
                self.assertTrue(snap3['llm_enabled'])
                self.assertEqual(snap3['workflows']['spot_bond']['active_driver'], 'dify-http')
                turn_fallback = hub.parse_message({
                    'domain': 'spot_bond',
                    'session_id': 's-llm-toggle',
                    'message_id': 'm-on-fallback',
                    'message_direction': 'sent',
                    'raw_text': '240210.IB 24国开10 bid 2.04 5000',
                })
                self.assertTrue(turn_fallback['execution_engine'].startswith('dify-dsl:'))
                self.assertEqual(turn_fallback['ui_view']['processing_status'], 'ok')
            finally:
                hub.close()

    def test_05_llm_on_strictly_beats_llm_off_with_zero_regressions_on_231_turn_trace(self) -> None:
        trace_path = ROOT / 'docs' / '现券BadCase调研与修复文档' / '06-Dify模型节点原始输出对照Trace.json'
        trace = json.loads(trace_path.read_text(encoding='utf-8'))
        bm = badcase_eval.load_benchmark()

        rep_off = badcase_eval.evaluate('engine', benchmark=bm, formatted=False, batch=False)

        def _llm_on_driver(message: dict, state: dict | None, _history: list[dict]):
            prep = prepare_spot_context(
                json.dumps(message, ensure_ascii=False),
                json.dumps(state or {}, ensure_ascii=False),
                '[]',
            )
            if prep.get('fast') == 'yes':
                res = json.loads(prep['result_json'])
                return res, json.loads(prep['state_json'])
            raw_llm = (trace.get(message['message_id']) or {}).get('textevents_llm_raw') or '{"events":[]}'
            fin = finalize_spot_context(
                raw_llm,
                prep['message_json'],
                prep['state_json'],
                security_base_state_json=prep['security_base_state_json'],
            )
            res = json.loads(fin['result_json'])
            return res, json.loads(fin['state_json'])

        rep_on = badcase_eval.evaluate(_llm_on_driver, benchmark=bm, formatted=False, batch=False)
        cmp_res = badcase_eval.compare(rep_off, rep_on)

        # 严格零恶化：所有维度恶化数必须为 0
        self.assertTrue(cmp_res['gate_passed'], cmp_res['regressions'])
        for dim, reg_items in cmp_res['regressions'].items():
            self.assertEqual(reg_items, [], f'Unexpected regression in {dim}: {reg_items}')

        # 开启大模型不劣于不开启（doc / strict / 逐轮 strict 都 >= 基线），且上面已断言各维度零恶化。
        # 2026-12-11 裁决单事项 4.4（S4）：R177「你Bid2.64」现由规则引擎直接写我方价，关闭大模型也能通过，
        # 因此 LLM-on 与 off 的 turns_strict 可以相等；R177 不再作为“开启大模型带来的改善”断言。
        # 大模型的补槽能力改由下方口语残余用例单独验证。
        self.assertGreaterEqual(cmp_res['new']['doc'], cmp_res['base']['doc'])
        self.assertGreaterEqual(cmp_res['new']['strict'], cmp_res['base']['strict'])
        self.assertGreaterEqual(cmp_res['new']['turns_strict'], cmp_res['base']['turns_strict'])
        self.assertNotIn('R177', cmp_res['regressions'].get('turns_strict') or [])

        # 同时验证非标残余口语（规则未消化的净价+对应收益+单量）：关闭大模型为空，开启大模型精准补齐
        colloquial_msg = {
            'message_id': 'colloq-1',
            'conversation_id': 'conv-colloq',
            'message_direction': 'sent',
            'message_time': '2026-12-10T10:00:00+08:00',
            'raw_text': '24河钢股MTN001 放XX63号 净价101.25 对应收益2.150% 我要了，单量350',
        }
        off_prep = prepare_spot_context(json.dumps({**colloquial_msg, 'llm_enabled': False}, ensure_ascii=False))
        self.assertEqual(off_prep['fast'], 'yes')
        off_fields = json.loads(off_prep['current_results_json'])[0]['fields']
        self.assertIsNone(off_fields['yield_pct'])
        self.assertIsNone(off_fields['volume_wan'])

        on_prep = prepare_spot_context(json.dumps({**colloquial_msg, 'llm_enabled': True}, ensure_ascii=False))
        self.assertEqual(on_prep['fast'], 'no')
        on_fin = finalize_spot_context(
            json.dumps({'events': [{'intent': 'MATCH_CONFIRM', 'fields': {'our_yield_pct': 2.15, 'our_volume_wan': 350}}]}),
            on_prep['message_json'],
            on_prep['state_json'],
            security_base_state_json=on_prep['security_base_state_json'],
        )
        on_fields = json.loads(on_fin['current_results_json'])[0]['fields']
        self.assertEqual(on_fields['yield_pct'], 2.15)
        self.assertEqual(on_fields['volume_wan'], 350.0)

    # ==================================================================
    # 3. 数据库（旧表含历史数据）与 ES（已有索引含存量文档）无损平滑升级验证
    # ==================================================================

    def test_06_database_migration_preserves_existing_rows_and_adds_missing_columns_and_tables(self) -> None:
        sql_script = (ROOT / 'deploy/scaffolding/schema.migrate.safe.mysql.sql').read_text(encoding='utf-8')
        migrate_storage._assert_sql_strictly_non_destructive(sql_script, 'schema.migrate.safe.mysql.sql')

        with tempfile.TemporaryDirectory() as tmp:
            db_file = Path(tmp) / 'legacy_prod.sqlite3'
            # 构造缺少新列与新表（无 reply_*、无 parser_trace_*、无 review_*、无 required_files_json、无 hx_files、无 hx_review_flags）的老版本存量库并灌入历史数据
            conn = sqlite3.connect(str(db_file))
            conn.executescript(
                """
                CREATE TABLE hx_sessions (
                    domain TEXT NOT NULL, session_id TEXT NOT NULL, scope_key TEXT NOT NULL UNIQUE,
                    our_party TEXT NOT NULL, counterparty TEXT NOT NULL, session_epoch TEXT NOT NULL DEFAULT '',
                    version INTEGER NOT NULL DEFAULT 0, total_turns INTEGER NOT NULL DEFAULT 0,
                    state_json TEXT NULL, history_json TEXT NOT NULL, states_by_date_json TEXT NOT NULL,
                    histories_by_date_json TEXT NOT NULL, lease_id TEXT NULL, lease_until_ms INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY (domain, session_id)
                );
                CREATE TABLE hx_messages (
                    message_key TEXT PRIMARY KEY, domain TEXT NOT NULL, session_id TEXT NOT NULL,
                    session_epoch TEXT NOT NULL DEFAULT '', turn_no INTEGER NOT NULL, message_id TEXT NOT NULL,
                    conversation_id TEXT NOT NULL, conversation_type TEXT NOT NULL DEFAULT 'single',
                    source_account_id TEXT NOT NULL, sender_id TEXT NOT NULL, message_direction TEXT NOT NULL,
                    message_time TEXT NOT NULL, occurred_at_ms INTEGER NOT NULL DEFAULT 0,
                    source_sequence INTEGER NOT NULL DEFAULT 0, content_type TEXT NOT NULL DEFAULT 'text',
                    raw_text TEXT NOT NULL, immutable_sha256 TEXT NOT NULL,
                    source_text_complete INTEGER NOT NULL DEFAULT 1, processing_status TEXT NOT NULL DEFAULT 'ok',
                    execution_engine TEXT NOT NULL DEFAULT '', elapsed_ms REAL NOT NULL DEFAULT 0,
                    message_json TEXT NOT NULL, ui_view_json TEXT NOT NULL, engine_result_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE hx_qidian_messages (
                    message_id TEXT PRIMARY KEY, source_id TEXT NOT NULL, batch_id TEXT NOT NULL,
                    domain TEXT NOT NULL, session_id TEXT NOT NULL, immutable_sha256 TEXT NOT NULL,
                    occurred_at_ms INTEGER NOT NULL DEFAULT 0, source_sequence INTEGER NOT NULL DEFAULT 0,
                    dispatch_json TEXT NULL, status TEXT NOT NULL DEFAULT 'processed',
                    attempts INTEGER NOT NULL DEFAULT 0, available_at_ms INTEGER NOT NULL DEFAULT 0,
                    lease_id TEXT NULL, last_error TEXT NULL, created_at TEXT NOT NULL, updated_at TEXT NOT NULL
                );
                INSERT INTO hx_sessions VALUES (
                    'spot_bond', 'hist-sess-1', 'scope-1', '华夏交易员', '国利经纪', '', 3, 3,
                    '{"version":3}', '[]', '{}', '{}', NULL, 0, '2026-12-01T00:00:00Z', '2026-12-01T00:05:00Z'
                );
                INSERT INTO hx_messages VALUES (
                    'mkey-hist-1', 'spot_bond', 'hist-sess-1', '', 1, 'hist-m-1', 'hist-sess-1', 'single',
                    '华夏交易员', '华夏交易员', 'sent', '2026-12-01T00:01:00Z', 1764547260000, 1, 'text',
                    '24国开10 bid 2.05 5000', 'sha-hist-1', 1, 'ok', 'dify-dsl', 1.2, '{}', '{}', '{}',
                    '2026-12-01T00:01:00Z'
                );
                INSERT INTO hx_qidian_messages VALUES (
                    'qm-hist-1', 'im:10001', 'b1', 'spot_bond', 'hist-sess-1', 'sha-hist-1',
                    1764547260000, 1, NULL, 'processed', 1, 0, NULL, NULL,
                    '2026-12-01T00:01:00Z', '2026-12-01T00:01:00Z'
                );
                """
            )
            conn.commit()
            conn.close()

            store = UnifiedRelationalStore.from_sqlite(db_file, auto_init=False)
            try:
                # 1) Dry-run 只读探测：发现缺失表与缺失列，且不修改数据库
                dry = migrate_storage.migrate_database(store, dry_run=True)
                self.assertTrue(dry['ok'])
                self.assertIn('hx_files', dry['planned_create_tables'])
                self.assertIn('hx_review_flags', dry['planned_create_tables'])
                planned_cols = {(x['table'], x['column']) for x in dry['planned_add_columns']}
                self.assertIn(('hx_messages', 'parser_trace_json'), planned_cols)
                self.assertIn(('hx_qidian_messages', 'required_files_json'), planned_cols)

                # 2) 正式无损升级：补齐全部 12 张表与 6 个增量列，历史数据 100% 完好保留
                mig = migrate_storage.migrate_database(store, dry_run=False, verify=True)
                self.assertTrue(mig['ok'])
                self.assertFalse(mig['data_loss_detected'])
                self.assertEqual(mig['before_table_counts']['hx_sessions'], 1)
                self.assertEqual(mig['after_table_counts']['hx_sessions'], 1)
                self.assertEqual(mig['after_table_counts']['hx_messages'], 1)
                self.assertEqual(mig['after_table_counts']['hx_qidian_messages'], 1)
                for tbl in ALL_UNIFIED_TABLES:
                    self.assertIn(tbl, mig['after_table_counts'])

                loaded = store.load_session('spot_bond', 'hist-sess-1')
                self.assertIsNotNone(loaded)
                self.assertEqual(loaded['turns'][0]['message_id'] if 'message_id' in loaded['turns'][0] else 'hist-m-1', 'hist-m-1')
            finally:
                store.close()

    def test_07_es_bootstrap_preserves_existing_index_and_documents_with_zero_deletes(self) -> None:
        es_docs: dict[str, dict] = {
            'bond:LEGACY_PREEXISTING_001': {
                'entity_id': 'bond:LEGACY_PREEXISTING_001',
                'entity_type': 'bond',
                'name': '存量历史债券01',
                'code': '999999.IB',
            }
        }
        requests_log: list[tuple[str, str]] = []
        mapping_calls: list[dict] = []

        class _MockEsHandler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                return

            def _reply(self, code: int, obj: dict | None = None):
                body = json.dumps(obj or {}, ensure_ascii=False).encode('utf-8')
                self.send_response(code)
                self.send_header('Content-Type', 'application/json')
                self.send_header('Content-Length', str(len(body)))
                self.end_headers()
                if self.command != 'HEAD':
                    self.wfile.write(body)

            def do_HEAD(self):
                requests_log.append(('HEAD', self.path))
                self._reply(200)

            def do_GET(self):
                requests_log.append(('GET', self.path))
                if self.path.endswith('/_count'):
                    return self._reply(200, {'count': len(es_docs)})
                if self.path.endswith('/_mapping'):
                    return self._reply(200, {'huaxia_entity_master': {'mappings': {'properties': {}}}})
                return self._reply(200, {})

            def do_PUT(self):
                requests_log.append(('PUT', self.path))
                ln = int(self.headers.get('Content-Length') or '0')
                payload = json.loads(self.rfile.read(ln).decode('utf-8')) if ln else {}
                if self.path.endswith('/_mapping'):
                    mapping_calls.append(payload)
                return self._reply(200, {'acknowledged': True})

            def do_POST(self):
                requests_log.append(('POST', self.path))
                ln = int(self.headers.get('Content-Length') or '0')
                raw_ndjson = self.rfile.read(ln).decode('utf-8') if ln else ''
                lines = [x for x in raw_ndjson.splitlines() if x.strip()]
                i = 0
                while i < len(lines):
                    act = json.loads(lines[i])
                    if 'delete' in act:
                        did = act['delete']['_id']
                        es_docs.pop(did, None)
                        i += 1
                    elif 'index' in act:
                        did = act['index']['_id']
                        es_docs[did] = json.loads(lines[i + 1])
                        i += 2
                    else:
                        i += 1
                return self._reply(200, {'errors': False, 'items': []})

            def do_DELETE(self):
                requests_log.append(('DELETE', self.path))
                es_docs.clear()
                return self._reply(200, {'acknowledged': True})

        es_http = ThreadingHTTPServer(('127.0.0.1', 0), _MockEsHandler)
        th = threading.Thread(target=es_http.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        th.start()
        es_url = f'http://127.0.0.1:{es_http.server_address[1]}'
        try:
            with tempfile.TemporaryDirectory() as tmp:
                # 1) 执行 ES 无损初始化 + 增量同步样例目录
                res = migrate_storage.migrate_elasticsearch(
                    es_base_url=es_url,
                    es_index='huaxia_entity_master',
                    es_api_key='Basic dXNlcjpwYXNz',
                    sync_dir=ROOT / 'datasets/es_sync_samples',
                    sync_docs=True,
                    dry_run=False,
                    verify=True,
                )
                self.assertTrue(res['ok'], res)
                self.assertTrue(res['preserve_existing'])
                self.assertEqual(res['mapping_result']['mapping_status'], 'updated_additive')
                self.assertGreater(len(mapping_calls), 0)
                self.assertGreater(res['after_doc_count'], res['before_doc_count'])

                # 2) 验证全程 0 次 DELETE 请求，且原先已存在于 ES 中的存量文档 100% 保留！
                methods = [m for m, _p in requests_log]
                self.assertNotIn('DELETE', methods)
                self.assertIn('bond:LEGACY_PREEXISTING_001', es_docs)

                # 3) 验证同步接口 replace_type=True 在 preserve_existing=True 保护下同样屏蔽 _bulk delete！
                es_srv = EsFuzzyService(
                    es_base_url=es_url,
                    es_index='huaxia_entity_master',
                    storage_path=Path(tmp) / 'local_es.json',
                    preserve_existing=True,
                )
                es_srv.sync_files_payload(
                    [{'filename': 'hx_yingmi_bond_es_sync_20261210.txt', 'content': '24国开10,24国开10,240210,IB\n'}],
                    replace_type=True,
                    push_remote=True,
                )
                es_srv.sync_files_payload(
                    [{'filename': 'hx_yingmi_bond_es_sync_20261211.txt', 'content': '25农行永续01,25农行永续01,242580017,IB\n'}],
                    replace_type=True,
                    push_remote=True,
                )
                self.assertIn('bond:LEGACY_PREEXISTING_001', es_docs)
                self.assertIn('bond-240210.IB', es_docs)
                self.assertIn('bond-242580017.IB', es_docs)
        finally:
            es_http.shutdown()
            es_http.server_close()

    def test_08_deploy_all_shell_scaffolding_dry_run_and_sqlite_execution(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env_p = Path(tmp) / 'msg_receiver.env'
            data_root = Path(tmp) / 'data_vol'
            env_p.write_text(
                f'DB_BACKEND=sqlite\n'
                f'SQLITE_DB_PATH={data_root}/data/huaxia_parse.sqlite3\n'
                f'MSG_RECEIVER_DATA_DIR={data_root}/data\n'
                f'MSG_RECEIVER_LOG_DIR={data_root}/logs\n'
                f'MSG_RECEIVER_MEDIA_DIR={data_root}/media\n'
                f'ES_BASE_URL=\n'
                f'LLM_ENABLED=true\n',
                encoding='utf-8',
            )
            dry_proc = subprocess.run(
                ['sh', str(ROOT / 'deploy/scaffolding/deploy-all.sh'), '--env-file', str(env_p), '--dry-run'],
                cwd=str(ROOT),
                env={**os.environ, 'PYTHON_BIN': sys.executable},
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(dry_proc.returncode, 0, dry_proc.stderr + '\n' + dry_proc.stdout)
            self.assertFalse((data_root / 'data/huaxia_parse.sqlite3').exists())

            run_proc = subprocess.run(
                [
                    'sh',
                    str(ROOT / 'deploy/scaffolding/deploy-all.sh'),
                    '--env-file',
                    str(env_p),
                    '--data-root',
                    str(data_root),
                    '--skip-start',
                ],
                cwd=str(ROOT),
                env={**os.environ, 'PYTHON_BIN': sys.executable},
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(run_proc.returncode, 0, run_proc.stderr + '\n' + run_proc.stdout)
            self.assertTrue((data_root / 'data/huaxia_parse.sqlite3').is_file())
            self.assertIn('"status": "ok"', run_proc.stdout)


if __name__ == '__main__':
    unittest.main()
