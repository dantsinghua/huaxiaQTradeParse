"""跨分支全特性融合集成验收测试（feat/separated-arch-db-integration + feat/msg-parser-and-badcase-rules）。

覆盖双分支交叉融合关键链路：
1. 多采集端总控路由 (ParserMasterRouter) + 现券森浦 Quebee 三接口 + 资金 5-Topic Kafka + /v1/mq/ws 实时保序流 + Staging 双轨隔离 + BadCase 精度/撤回/跨券拍板规则；
2. IM 附件缺失 424 原子退回与队头屏障恢复后，严格按序触发 Quebee 报文与 WebSocket 实时推送；
3. 业务主数据库双源模糊匹配 (MasterDataDbSource db_schedule/db_direct + primary_key) 与 preserve_existing 增量保护、同分歧义 (ambiguous_candidates) 及缺号防切片共存；
4. 资金解析大模型冲突仲裁 (RISK_RULE_LLM_CONFLICT / review_pending) 与小数精度保留、资金 Kafka 报文零污染同步产出；
5. 13 张统一表 <=767B MySQL 索引预算（含安全迁移 DDL 与既有数据零丢失演进）及前后端分离 UI 双套卡片契约。
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from deploy.scaffolding.migrate_storage import migrate_database  # noqa: E402
from huaxia.es_sync_fuzzy import EsFuzzyService  # noqa: E402
from huaxia.master_db_source import MasterDataDbSource  # noqa: E402
from huaxia.media_store import MediaStore  # noqa: E402
from huaxia.msg_receiver_service import (  # noqa: E402
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
)
from huaxia.parser_router import ParserMasterRouter  # noqa: E402
from huaxia.persistence import ALL_UNIFIED_TABLES, UnifiedRelationalStore  # noqa: E402
from huaxia.repo_parser import RepoPipeline  # noqa: E402
from huaxia.ws_hub import SimpleWebSocketClient  # noqa: E402

PNG_1X1 = (
    b'\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x01\x00\x00\x00\x01'
    b'\x08\x02\x00\x00\x00\x90wS\xde\x00\x00\x00\x0cIDATx\x9cc\xf8\xcf\xc0'
    b'\x00\x00\x03\x01\x01\x00\xc9\xfe\x92\xef\x00\x00\x00\x00IEND\xaeB`\x82'
)


def _http_call(base_url: str, method: str, path: str, body: dict | bytes | None = None, headers: dict | None = None) -> tuple[int, dict]:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    if isinstance(body, dict):
        raw = json.dumps(body, ensure_ascii=False).encode('utf-8')
        ctype = 'application/json; charset=utf-8'
    elif isinstance(body, (bytes, bytearray)):
        raw = bytes(body)
        ctype = 'application/octet-stream'
    else:
        raw = None
        ctype = None
    hdrs = {'Accept': 'application/json'}
    if ctype:
        hdrs['Content-Type'] = ctype
    if headers:
        hdrs.update(headers)
    req = urllib.request.Request(base_url + path, data=raw, headers=hdrs, method=method)
    try:
        with opener.open(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode('utf-8'))
    except urllib.error.HTTPError as he:
        with he:
            return he.code, json.loads(he.read().decode('utf-8'))


class MergedFeatAndParserFullIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        _p = patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0', 'IM_REORDER_WINDOW_MS': '0'}, clear=False)
        _p.start()
        self.addCleanup(_p.stop)

    def test_01_multi_collector_router_to_quebee_3topics_repo_5topics_and_ws_stream(self) -> None:
        """多采集端经总控路由同时驱动：现券 Quebee 三接口 + BadCase 规则 + 资金 5-Topic Kafka + /v1/mq/ws 保序推送 + Staging 双轨隔离。"""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            store = UnifiedRelationalStore.from_sqlite(tmp_p / 'merged_e2e.sqlite3')
            es_svc = EsFuzzyService(
                storage_path=tmp_p / 'es_local.json',
                sync_dir=ROOT / 'datasets' / 'es_sync_samples',
                preserve_existing=True,
            )
            router = ParserMasterRouter(
                default_parser='bond_parser',
                collector_routes={
                    'im-bond-01': 'bond_parser',
                    'im-repo-01': 'repo_parser',
                },
                collector_api_keys={'im-bond-01': 'bond-key-01'},
                collector_post_secrets={'im-repo-01': 'repo-hmac-01'},
            )
            hub = SessionEngineHub(
                db_store=store,
                es_service=es_svc,
                parser_router=router,
                spot_engine_driver='bond_parser',
                repo_engine_driver='repo_parser',
                media_store=MediaStore(tmp_p / 'media', db_store=store),
                llm_enabled=False,
                max_workers=4,
            )
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='adm-token'))
            th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
            th.start()
            host, port = srv.server_address
            base = f'http://{host}:{port}'
            adm = {'Authorization': 'Bearer adm-token'}
            bond_hdr = {'Authorization': 'Bearer bond-key-01'}
            ws_client = SimpleWebSocketClient(f'ws://{host}:{port}/v1/mq/ws?api_key=adm-token')
            try:
                snap = ws_client.recv_json(timeout_s=5.0)
                self.assertEqual(snap.get('type'), 'mq_snapshot')

                # 1) 现券采集端：包含跨券插话后无引用 "这个要" 拍板、4位小数保留、[withdraw msg] 忽略与正式成交单
                spot_turns = [
                    (1, True, '242580044.IB 25青岛农商行永续债01 2.4575 bid'),
                    (2, False, '4.9Y+N 242580044.IB 25青岛农商行永续债01 --/2.4625* --/2000 AAA 中债估值:2.4500 国利'),
                    (3, True, '257357.SH 25华源C2 2.45 bid'),
                    (4, True, '这个要'),
                    (5, False, '[withdraw msg]撤回上一条闲聊'),
                    (6, False, '【国利】 1) 买入 4.9Y+NY 242580044.IB 25青岛农商行永续债01 2.4625行权 2000 12.10+0 上饶银行 出给 华夏理财'),
                ]
                for seq_n, is_sent, txt in spot_turns:
                    ev = {
                        'post_type': 'message_sent' if is_sent else 'message',
                        'message_type': 'private',
                        'self_id': '10001',
                        'user_id': '10001' if is_sent else '20001',
                        'target_id': '20001' if is_sent else '10001',
                        'message_id': f'sp-m{seq_n}',
                        'message_seq': seq_n,
                        'time': 1796880000 + seq_n * 5,
                        'message': [{'type': 'text', 'data': {'text': txt}}],
                    }
                    code_s, resp_s = _http_call(base, 'POST', '/v1/messages', ev, headers=bond_hdr)
                    self.assertEqual(code_s, 200, resp_s)
                    self.assertEqual(resp_s['target_parser'], 'bond_parser')
                hub.drain_async_queues(max_items=30)

                spot_detail = hub.get_session_detail('spot_bond', '10001:private:20001')
                self.assertIsNotNone(spot_detail)
                s_turns = spot_detail['turns']
                self.assertEqual(len(s_turns), 6)
                # Turn 4 ("这个要") 跳过未响应的 25华源C2，精准拍板 25青岛农商行永续债01 且保留 4 位小数 2.4625
                t4_rows = s_turns[3]['business_rows']
                self.assertEqual(t4_rows[0]['bond_name'], '25青岛农商行永续债01')
                self.assertEqual(t4_rows[0]['our_price'], 2.4625)
                self.assertEqual(t4_rows[0]['our_volume_wan'], 2000.0)
                # Turn 5 ([withdraw msg]) 业务可感知视图忽略输出 0 行
                self.assertEqual(s_turns[4]['business_rows'], [])
                # Turn 6 正式成交单产出独立 bd-... 成交 ID + Quebee deal_details 报文
                t6_rows = s_turns[5]['business_rows']
                self.assertEqual(len(t6_rows), 1)
                self.assertEqual(t6_rows[0]['intent_category'], '成交')
                self.assertTrue(t6_rows[0]['deal_id'].startswith('bd-'))
                self.assertEqual(t6_rows[0]['deal_price_display'], '2.4625')
                self.assertEqual(t6_rows[0]['exercise_type'], '行权')
                self.assertEqual(t6_rows[0]['settlement_date'], '12月10日')

                # 2) 资金采集端：先投递无 message_seq 原始采集消息（剥离 base64 -> huaxia.repo.message），再投递带 HMAC 签名的有序资金行情+成交+对券+验券
                raw_col = {
                    'post_type': 'message',
                    'message_type': 'private',
                    'self_id': '华夏资金台',
                    'user_id': '国泰海通资金台',
                    'message_id': 'raw-repo-001',
                    'time': '2026-12-10T10:20:00+08:00',
                    'message': [
                        {'type': 'text', 'data': {'text': '7D 1.565% 5000万 押信用'}},
                        {'type': 'image', 'data': {'file_id': 'FID_RAW_01', 'data_base64': 'QUJDRA=='}},
                    ],
                }
                raw_bytes = json.dumps(raw_col, ensure_ascii=False).encode('utf-8')
                raw_sig = 'sha1=' + hmac.new(b'repo-hmac-01', raw_bytes, hashlib.sha1).hexdigest()
                c_raw, r_raw = _http_call(
                    base,
                    'POST',
                    '/v1/messages',
                    raw_bytes,
                    headers={'X-Signature': raw_sig, 'X-Huaxia-Collector-Id': 'im-repo-01', 'Content-Type': 'application/json'},
                )
                self.assertEqual(c_raw, 200, r_raw)
                self.assertTrue(r_raw.get('raw_message_emitted'))

                repo_turns = [
                    (1, False, '出 7d 1.565% 5000万 押AAA信用'),
                    (2, True, '中粮福临广盈7号借7D，5000万，1.565%，发国泰海通的君德利A'),
                    (3, True, '押券 1105001 5000万'),
                    (4, False, '1105001 95折 通过\n好的成交'),
                ]
                for seq_n, is_sent, txt in repo_turns:
                    ev_r = {
                        'post_type': 'message_sent' if is_sent else 'message',
                        'message_type': 'private',
                        'self_id': '30001',
                        'user_id': '30001' if is_sent else '40001',
                        'target_id': '40001' if is_sent else '30001',
                        'message_id': f'rp-m{seq_n}',
                        'message_seq': seq_n,
                        'time': 1796880100 + seq_n * 5,
                        'message': [{'type': 'text', 'data': {'text': txt}}],
                    }
                    b_r = json.dumps(ev_r, ensure_ascii=False).encode('utf-8')
                    s_r = 'sha1=' + hmac.new(b'repo-hmac-01', b_r, hashlib.sha1).hexdigest()
                    cr, rr = _http_call(
                        base,
                        'POST',
                        '/v1/messages',
                        b_r,
                        headers={'X-Signature': s_r, 'X-Huaxia-Collector-Id': 'im-repo-01', 'Content-Type': 'application/json'},
                    )
                    self.assertEqual(cr, 200, rr)
                    self.assertEqual(rr['target_parser'], 'repo_parser')
                hub.drain_async_queues(max_items=30)

                # 校验业务 MQ 消息 (/v1/mq/messages) 覆盖 Quebee 三接口与资金五路 Topic，且绝不含 staging 消息
                c_mq, mq_resp = _http_call(base, 'GET', '/v1/mq/messages?limit=100', headers=adm)
                self.assertEqual(c_mq, 200)
                mq_items = mq_resp.get('messages') if 'messages' in mq_resp else mq_resp['items']
                topics_seen = {it['topic'] for it in mq_items}
                self.assertTrue({'quebee.inquiry', 'quebee.quote_new', 'quebee.deal_details'} <= topics_seen, topics_seen)
                self.assertTrue(
                    {
                        'huaxia.repo.message',
                        'huaxia.repo.quote',
                        'huaxia.repo.deal',
                        'huaxia.repo.collateral.match',
                        'huaxia.repo.collateral.verify',
                    } <= topics_seen,
                    topics_seen,
                )
                self.assertNotIn('huaxia.parse.bond', topics_seen)
                self.assertNotIn('huaxia.parse.repo', topics_seen)
                for it in mq_items:
                    self.assertEqual(hashlib.sha256(it['payload_json'].encode('utf-8')).hexdigest(), it['payload_sha256'])
                    if it['domain'] == 'money_market':
                        self.assertFalse(it['topic'].startswith('quebee.'))

                # 校验 Staging Outbox (/v1/mq/outbox & list_staged) 独立完整
                staged_bond = hub.mq_publisher.list_staged(topic='huaxia.parse.bond', limit=50)
                staged_repo = hub.mq_publisher.list_staged(topic='huaxia.parse.repo', limit=50)
                self.assertEqual(len(staged_bond), 6)
                self.assertEqual(len(staged_repo), 5)

                # 校验 K5 数据库落表分离：询价单 is_deal=0 (si-/i-)，独立成交单 is_deal=1 (bd-/rd-)
                db_deals = store.query_inquiries(is_deal=True, limit=50)['items']
                db_inqs = store.query_inquiries(is_deal=False, limit=50)['items']
                self.assertGreaterEqual(len(db_deals), 2)
                self.assertTrue(all(d['inquiry_id'].startswith(('bd-', 'rd-')) for d in db_deals))
                self.assertTrue(all(i['inquiry_id'].startswith(('si-', 'i-')) for i in db_inqs))

                # 校验 WebSocket 实时收到 mq_event 且绝未混入 staging 包
                # 累计等待：Kafka 冷启动/高负载时首包可能晚到。单次 recv 仍短超时；未收够 6 条前空等不退出，
                # 总超时 8s；收够后再把已到达的包读空（一次短超时无包即停），保证 staging 检查覆盖全部已到包。
                ws_events = []
                ws_deadline = time.monotonic() + 8.0
                while time.monotonic() < ws_deadline:
                    try:
                        ev_ws = ws_client.recv_json(timeout_s=0.35)
                    except Exception:
                        ev_ws = None
                    if not ev_ws:
                        if len(ws_events) >= 6:
                            break
                        time.sleep(0.05)
                        continue
                    if ev_ws.get('type') == 'mq_event':
                        ws_events.append(ev_ws)
                self.assertGreaterEqual(len(ws_events), 6)
                self.assertTrue(all(e.get('route') != 'staging' for e in ws_events))
            finally:
                ws_client.close()
                srv.shutdown()
                srv.server_close()
                hub.close()

    def test_02_atomic_424_file_barrier_with_quebee_and_ws_ordered_release(self) -> None:
        """IM 缺失文件触发 424 原子退回与队头屏障，补传文件重发后按严格顺序产出 Quebee 报文并保留 4 位小数。"""
        for with_transcription in (False, True):
            with self.subTest(with_transcription=with_transcription):
                self._check_image_and_quote_replay(with_transcription)

    def _check_image_and_quote_replay(self, with_transcription):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            store = UnifiedRelationalStore.from_sqlite(tmp_p / 'barrier_quebee.sqlite3')
            hub = SessionEngineHub(
                db_store=store,
                spot_engine_driver='bond_parser',
                media_store=MediaStore(tmp_p / 'media', db_store=store),
                llm_enabled=with_transcription,
            )
            if with_transcription:
                # 只模拟 F-E 的上传和转录返回。原附件仍经过接收、重试、规则和实际消息队列。
                from unittest.mock import Mock
                from huaxia.bond_parser.driver import EmbeddedBondParserDriver
                from huaxia.bond_parser.pipeline import BondPipeline
                from huaxia.msg_parser.config import ParserConfig
                from huaxia.msg_parser.llm.executor import FlowResult
                from huaxia.msg_parser.policy import LlmPolicy

                transcript = '备忘记录'
                pipeline = BondPipeline(
                    config=ParserConfig(initial_policy=LlmPolicy(vision='assist')),
                    fuzzy_service=hub.business_es_service,
                    spot_mode='msg_parser',
                )
                image_client = Mock()
                image_client.upload_image.return_value = {'id': 'local-file'}
                pipeline.executor.get_client = lambda flow: image_client if flow == 'F-E' else None
                pipeline.executor.run_one = Mock(return_value=FlowResult(
                    flow='F-E', segment_id='vision', status='ok', output={'transcription': transcript},
                ))
                pipeline.rule_engine.run = Mock(wraps=pipeline.rule_engine.run)
                hub.spot_parser_driver = EmbeddedBondParserDriver(pipeline)
            srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='tok-b'))
            th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
            th.start()
            host, port = srv.server_address
            base = f'http://{host}:{port}'
            hdr = {'Authorization': 'Bearer tok-b'}
            try:
                fid = hashlib.sha256(PNG_1X1).hexdigest()
                m1 = {
                    'post_type': 'message_sent',
                    'message_type': 'private',
                    'self_id': '1001',
                    'user_id': '1001',
                    'target_id': '2002',
                    'message_id': 'b-1',
                    'message_seq': 1,
                    'time': 1796890010,
                    'message': [
                        {'type': 'image', 'data': {'file_id': fid}},
                        {'type': 'text', 'data': {'text': '240210.IB 24国开10 2.1575 bid 3000'}},
                    ],
                }
                m2 = {
                    'post_type': 'message',
                    'message_type': 'private',
                    'self_id': '1001',
                    'user_id': '2002',
                    'message_id': 'b-2',
                    'message_seq': 2,
                    'time': 1796890020,
                    'message': [{'type': 'text', 'data': {'text': '3.5Y 240210.IB 24国开10 --/2.1575* --/5000 中债2.1500 国利'}}],
                }
                c1, r1 = _http_call(base, 'POST', '/v1/messages', m1, headers=hdr)
                self.assertEqual(c1, 424, r1)
                self.assertTrue(r1.get('atomic_rollback'))

                c2, r2 = _http_call(base, 'POST', '/v1/messages', m2, headers=hdr)
                self.assertEqual(c2, 200, r2)
                hub.drain_async_queues(max_items=10)
                self.assertEqual(hub.mq_publisher.list_messages(limit=20), [])

                # 补传文件并重发 m1 -> m1(seq=1) 与 m2(seq=2) 按严格因果顺序放行并生成 Quebee quote_new 与 inquiry
                cu, ru = _http_call(
                    base,
                    'POST',
                    '/v1/files?name=q.png&type=image',
                    PNG_1X1,
                    headers={**hdr, 'X-File-SHA256': fid, 'Content-Type': 'image/png'},
                )
                self.assertEqual(cu, 200, ru)

                c1_ok, _ = _http_call(base, 'POST', '/v1/messages', m1, headers=hdr)
                self.assertEqual(c1_ok, 200)
                hub.drain_async_queues(max_items=10)

                sess = hub.get_session_detail('spot_bond', '1001:private:2002')
                self.assertIsNotNone(sess)
                self.assertEqual([t['turn_no'] for t in sess['turns']], [1, 2])
                initial_turn, later_turn = sess['turns']
                self.assertTrue(initial_turn['message'].get('images_present'))
                self.assertTrue(initial_turn['message'].get('attachments'))
                self.assertFalse(initial_turn['engine_result']['deal_results'])
                self.assertFalse(later_turn['engine_result']['deal_results'])
                if not with_transcription:
                    # 禁用转录时，附件正文不能独自开询价。后一条只能提供对手行情。
                    self.assertEqual(initial_turn['engine_result']['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
                    self.assertFalse(initial_turn['business_rows'])
                    only_market, = later_turn['business_rows']
                    self.assertEqual(only_market['intent_category'], '行情')
                    self.assertIsNone(only_market.get('our_price'))
                    self.assertFalse(only_market.get('inquiry_id'))
                    self.assertEqual(only_market['ofr_price'], 2.1575)
                    self.assertEqual(later_turn['engine_result']['quote_results'][0]['fields']['ofr_yield_pct'], 2.1575)
                    self.assertFalse(hub.mq_publisher.list_messages(limit=20))
                    return

                image_client.upload_image.assert_called_once()
                self.assertEqual(image_client.upload_image.call_args.args[0], PNG_1X1)
                pipeline.executor.run_one.assert_called_once()
                self.assertEqual(pipeline.executor.run_one.call_args.args[0].flow, 'F-E')
                first_pass = pipeline.rule_engine.run.call_args_list[0].args[0]
                self.assertEqual(first_pass['source_raw_text'], initial_turn['message']['raw_text'])
                self.assertEqual(first_pass['raw_text'], (initial_turn['message']['raw_text'] + '\n' + transcript).strip())
                self.assertEqual(first_pass['ocr_status'], 'ok')
                earlier_row, = initial_turn['business_rows']
                retained_row, = later_turn['business_rows']
                self.assertTrue(earlier_row['inquiry_id'])
                self.assertEqual(retained_row['inquiry_id'], earlier_row['inquiry_id'])
                self.assertEqual(earlier_row['our_price'], 2.1575)
                self.assertEqual(sess['turns'][1]['business_rows'][0]['our_price'], 2.1575)
                mq_msgs = hub.mq_publisher.list_messages(limit=20)
                self.assertTrue(any(m['topic'] == 'quebee.quote_new' for m in mq_msgs))
                self.assertTrue(any(m['topic'] == 'quebee.inquiry' for m in mq_msgs))
                send_times = [m['send_time_ms'] for m in mq_msgs]
                self.assertEqual(send_times, sorted(send_times))
            finally:
                srv.shutdown()
                srv.server_close()
                hub.close()

    def test_03_master_db_dual_source_fuzzy_plus_preserve_existing_and_ambiguous_tie(self) -> None:
        """业务库 MasterDataDbSource 双源抽取 + preserve_existing 增量同步 + 同分歧义标记 + 缺号防机构误切片。"""
        with tempfile.TemporaryDirectory() as tmp:
            tmp_p = Path(tmp)
            master_sqlite = tmp_p / 'master_biz.sqlite3'
            conn = sqlite3.connect(master_sqlite)
            try:
                conn.executescript(
                    """
                    CREATE TABLE t_trust_plan (
                        plan_pk VARCHAR(64) PRIMARY KEY,
                        full_name VARCHAR(255),
                        short_name VARCHAR(255),
                        std_code VARCHAR(64),
                        is_active INT
                    );
                    INSERT INTO t_trust_plan VALUES
                        ('PK_ZL_GY07', '中粮信托-福临广盈7号集合资金信托计划', '中粮福临广盈7号', 'ZLGY07', 1),
                        ('PK_ZL_GC07', '中粮信托-福临广成7号集合资金信托计划', '中粮福临广成7号', 'ZLGC07', 1);
                    CREATE TABLE t_org (
                        org_pk VARCHAR(64) PRIMARY KEY,
                        org_full VARCHAR(255),
                        org_short VARCHAR(255),
                        org_code VARCHAR(64),
                        is_active INT
                    );
                    INSERT INTO t_org VALUES ('PK_ORG_ZL', '中粮信托有限责任公司', '中粮信托', 'ORG_ZL', 1);
                    """
                )
                conn.commit()
            finally:
                conn.close()

            db_src = MasterDataDbSource(
                dialect='sqlite',
                sqlite_path=master_sqlite,
                table_mappings={
                    'bond': {'enabled': False},
                    'product': {'enabled': False},
                    'plan': {
                        'enabled': True,
                        'table': 't_trust_plan',
                        'pk_column': 'plan_pk',
                        'name_column': 'full_name',
                        'short_name_column': 'short_name',
                        'code_column': 'std_code',
                        'status_column': 'is_active',
                        'active_values': ['1'],
                    },
                    'institution': {
                        'enabled': True,
                        'table': 't_org',
                        'pk_column': 'org_pk',
                        'name_column': 'org_full',
                        'short_name_column': 'org_short',
                        'code_column': 'org_code',
                        'status_column': 'is_active',
                        'active_values': ['1'],
                    },
                },
            )
            svc = EsFuzzyService(
                storage_path=tmp_p / 'es_dual.json',
                source_mode='db_schedule',
                db_source=db_src,
                preserve_existing=True,
            )
            sync_res = svc.sync_from_database(push_remote=False)
            self.assertTrue(sync_res.get('ok', True))
            self.assertTrue(svc.status_snapshot()['preserve_existing'])

            # 1) 按业务库主键精确反查
            by_pk = svc.lookup_by_primary_key('plan', 'PK_ZL_GY07')
            self.assertIsNotNone(by_pk)
            self.assertEqual(by_pk['code'], 'ZLGY07')

            # 2) "中粮福临7号" 同时等距命中广盈7号与广成7号 -> lookup_best_entity 标记 ambiguous 并返回 ambiguous_candidates
            amb = svc.lookup_best_entity('中粮福临7号', ('plan',))
            self.assertIsNotNone(amb)
            self.assertEqual(amb['match_status'], 'ambiguous')
            self.assertTrue(amb['review_required'])
            self.assertGreaterEqual(len(amb.get('ambiguous_candidates') or []), 2)

            # 3) 缺号查询 "中粮福临广盈8号" 绝不能被误切片成机构 "中粮信托"
            absent = svc.fuzzy_match({'text': '中粮福临广盈8号', 'entity_types': ['institution', 'plan']})
            self.assertEqual(absent['matches'], [])

    def test_04_llm_conflict_arbitration_with_repo_kafka_and_decimal_preservation(self) -> None:
        """资金解析大模型冲突仲裁：保留规则 3 位小数利率 1.565%，产出风险标记且资金 Kafka 报文保持规则干净值。"""
        es_svc = EsFuzzyService(sync_dir=ROOT / 'datasets' / 'es_sync_samples')

        def _bad_llm(_msg, _st, _hist):
            return {
                'events': [
                    {
                        'event_type': 'new_inquiry',
                        'rate_pct': 9.99,
                        'amount_wan': 5000.0,
                    }
                ]
            }

        pipe = RepoPipeline(llm_enabled=True, llm_policy='assist', llm_client=_bad_llm, fuzzy_service=es_svc)
        resp = pipe.parse(
            {
                'message': {
                    'message_id': 'arb-1',
                    'conversation_id': 'conv-arb',
                    'message_direction': 'sent',
                    'message_time': '2026-12-10T14:00:00+08:00',
                    'raw_text': '青禾稳健19号借7D 5000万 1.565% 发海岳信托锦程8号，请问跨月还能做吗？',
                },
                'state': {},
                'history': [],
                'options': {'force_llm': True, 'session_id': 'conv-arb'},
            }
        )
        self.assertFalse(resp.parser_trace['fast_path'])
        self.assertTrue(resp.review_pending)
        self.assertTrue(any('CONFLICT' in f['code'] or f['code'] == 'LLM_DISAGREE' for f in resp.review_flags))
        # 规则 3 位小数 1.565 原样保留，不被模型 9.99 污染，也不被截断为 2 位小数
        self.assertEqual(resp.result['current_results'][0]['fields']['rate_pct'], 1.565)
        self.assertEqual(resp.business_rows[0]['our_rate_pct'], 1.565)
        self.assertTrue(resp.business_rows[0]['risk_flags_text'])
        deal_mq = [m for m in resp.mq_messages if m['topic'] == 'huaxia.repo.deal']
        self.assertEqual(len(deal_mq), 1)
        mq_body = json.loads(deal_mq[0]['payload_json'])
        rate_in_mq = (mq_body.get('data') or {}).get('ratePct', mq_body.get('ratePct'))
        self.assertAlmostEqual(float(rate_in_mq), 1.565, places=6)

    def test_05_safe_storage_migration_13_tables_767b_and_frontend_dual_ui_contracts(self) -> None:
        """旧库安全迁移保留历史数据并补齐 13 表全部新列；安全迁移 SQL 同样满足 <=767B 与零整数宽度；双前端契约共存。"""
        with tempfile.TemporaryDirectory() as tmp:
            legacy_db = Path(tmp) / 'legacy.sqlite3'
            conn = sqlite3.connect(legacy_db)
            try:
                conn.execute(
                    'CREATE TABLE hx_sessions (domain TEXT, session_id TEXT, active_epoch INTEGER, turn_count INTEGER, created_at TEXT, updated_at TEXT, PRIMARY KEY (domain, session_id))'
                )
                conn.execute("INSERT INTO hx_sessions VALUES ('spot_bond', 'legacy-s1', 1, 3, '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z')")
                conn.commit()
            finally:
                conn.close()

            store_mig = UnifiedRelationalStore.from_sqlite(legacy_db, auto_init=False)
            try:
                mig_report = migrate_database(store_mig)
                self.assertTrue(mig_report.get('ok'))
                self.assertFalse(mig_report.get('data_loss_detected'))
            finally:
                store_mig.close()

            conn2 = sqlite3.connect(legacy_db)
            try:
                tables = {r[0] for r in conn2.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                self.assertTrue(set(ALL_UNIFIED_TABLES) <= tables, set(ALL_UNIFIED_TABLES) - tables)
                kept = conn2.execute("SELECT turn_count FROM hx_sessions WHERE session_id='legacy-s1'").fetchone()
                self.assertEqual(kept, (3,))
                mq_cols = {r[1] for r in conn2.execute('PRAGMA table_info(hx_mq_outbox)')}
                self.assertTrue({'mq_message_id', 'event_id', 'payload_sha256', 'send_time_ms', 'fast_path', 'has_risk_conflict'} <= mq_cols)
            finally:
                conn2.close()

        # 校验安全迁移 SQL 同样无整数显示宽度 (TINYINT(1)/INT(11)) 且包含全部 13 张表
        safe_sql = (ROOT / 'deploy' / 'scaffolding' / 'schema.migrate.safe.mysql.sql').read_text(encoding='utf-8')
        self.assertIsNone(re.search(r'\b(?:TINYINT|SMALLINT|MEDIUMINT|INT|BIGINT)\s*\(\s*\d+\s*\)', safe_sql, re.I))
        for tbl in ALL_UNIFIED_TABLES:
            self.assertIn(tbl, safe_sql)

        # 校验前后端分离 UI 与内嵌测试台同时具备 Quebee/WS/主数据双源组件与风险告警/业务可感知要素卡
        fe_html = (ROOT / 'frontend' / 'index.html').read_text(encoding='utf-8')
        for dom_id in (
            'mq-ws-pill',
            'spot-active-bonds-card',
            'res-quebee-flags',
            'spot-risk-card',
            'spot-biz-card',
            'mm-risk-card',
            'mm-deal-card',
            'mm-biz-card',
            'mm-repo-deals-card',
            'mm-mq-stream-card',
            'es-cfg-source-mode',
            'kpi-mq-outbox',
        ):
            self.assertIn(f'id="{dom_id}"', fe_html)


if __name__ == '__main__':
    unittest.main()
