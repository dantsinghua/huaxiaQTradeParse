"""专项集成验证：
1. bond_parser (:18183) 与 repo_parser (:18184) 独立 HTTP / 嵌入式双模式一致性与自动回退；
2. 纯规则快路径直出 (fast_path=True, 0 LLM 调用) 与大模型冲突风险标记 (LLM_DISAGREE / RISK_RULE_LLM_CONFLICT:*)；
3. 业务可感知精简输出字段（代码/简称双向模糊补全、两位小数四舍五入、收益率/净价/全价、现券成交六要素与四类清算形式、资金成交新增/修改/撤销及全新独立成交ID bd-...!=si-... / rd-...!=i-...）；
4. msg_receiver 多会话并行同会话严格串行、MQ 出站暂存队列 (hx_mq_outbox) 及测试台风险标记展示。
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from huaxia.bond_parser import (
    BOND_BUSINESS_COLUMNS,
    BondParserHTTPServer,
    BondPipeline,
    EmbeddedBondParserDriver,
    HttpBondParserDriver,
    build_bond_business_rows,
    format_price_2d,
    make_bond_parser_handler,
)
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.msg_parser.config import ParserConfig
from huaxia.msg_receiver_service import (
    MsgReceiverHTTPServer,
    SessionEngineHub,
    make_receiver_handler,
)
from huaxia.persistence import UnifiedRelationalStore
from huaxia.repo_parser import (
    EmbeddedRepoParserDriver,
    HttpRepoParserDriver,
    REPO_BUSINESS_COLUMNS,
    RepoParserHTTPServer,
    RepoPipeline,
    make_repo_parser_handler,
)


def _msg(
    mid: str,
    text: str,
    direction: str = 'sent',
    *,
    conv_id: str = 'conv-test-1',
    msg_time: str = '2026-12-10T10:00:00+08:00',
    our_name: str = '华夏交易员',
    peer_name: str = '国利信用债',
) -> dict:
    return {
        'message_id': mid,
        'conversation_id': conv_id,
        'conversation_type': 'single',
        'source_account_id': 'hx-seat-01',
        'sender_id': our_name if direction == 'sent' else peer_name,
        'sender_name': our_name if direction == 'sent' else peer_name,
        'our_trader_name': our_name,
        'counterparty_name': peer_name,
        'message_direction': direction,
        'message_time': msg_time,
        'content_type': 'text',
        'raw_text': text,
        'source_text_complete': True,
    }


class BondAndRepoParserSplitAndMqTests(unittest.TestCase):
    def test_01_bond_parser_http_embedded_parity_fast_path_and_fallback(self) -> None:
        cfg = ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})
        pipe = BondPipeline(cfg, driver_mode='http')
        srv = BondParserHTTPServer(('127.0.0.1', 0), make_bond_parser_handler(pipe))
        th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        th.start()
        host, port = srv.server_address
        try:
            emb = EmbeddedBondParserDriver(BondPipeline(cfg, driver_mode='embedded'))
            http_drv = HttpBondParserDriver(f'http://{host}:{port}', endpoint_path='/v1/parse/bond')

            m1 = _msg('bp-m1', '2.96Y+2Y 282071.SH 26环湖01 中债2.0613 AA/-- 2.03*出5000', 'received')
            r_emb1 = emb.parse(m1, {}, [])
            r_http1 = http_drv.parse(m1, {}, [])
            self.assertEqual(r_emb1.engine_out['quote_results'], r_http1.engine_out['quote_results'])
            self.assertTrue(r_http1.parser_trace.get('fast_path'))
            self.assertEqual(r_http1.parser_trace.get('llm_calls'), [])

            # 关闭远端 HTTP 服务后自动降级回退本地确定性规则引擎
            srv.shutdown()
            m2 = _msg('bp-m2', '26环湖01 2.01 bid 3000', 'sent')
            r_fb = http_drv.parse(m2, r_http1.engine_out['state'], [m1])
            self.assertEqual(r_fb.engine_out['current_results'][0]['fields']['yield_pct'], 2.01)
            self.assertEqual(r_fb.engine_out['current_results'][0]['fields']['volume_wan'], 3000.0)
        finally:
            try:
                srv.shutdown()
            except Exception:
                pass
            srv.server_close()

    def test_02_bond_business_fields_price_forms_fuzzy_completion_and_six_deal_elements(self) -> None:
        self.assertEqual(format_price_2d(2.345), 2.35)
        self.assertEqual(format_price_2d(2.344), 2.34)
        self.assertEqual(len(BOND_BUSINESS_COLUMNS), 20)
        self.assertNotIn('settlement_form', dict(BOND_BUSINESS_COLUMNS))
        self.assertNotIn('清算形式', dict(BOND_BUSINESS_COLUMNS).values())

        with tempfile.TemporaryDirectory() as tmp:
            es_svc = EsFuzzyService(storage_path=Path(tmp) / 'es.json', preserve_existing=True)
            es_svc.sync_files_payload(
                [
                    {
                        'filename': 'hx_yingmi_bond_es_sync_20261210.txt',
                        'content': '2025年第一期光谷创新科创债券,25光创K1,259547,SH\n2024年国开行十年期金融债,24国开10,240210,IB\n',
                    }
                ],
                replace_type=False,
                push_remote=False,
            )

            emb = EmbeddedBondParserDriver(BondPipeline(ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})))
            state: dict = {}
            hist: list[dict] = []

            # 1) 只给代码不给简称 + 净价报价 -> 自动补全简称 "25光创K1"，报价形式="净价"
            m1 = _msg('bf-1', '259547.SH 净价99.115 bid 2000', 'sent')
            r1 = emb.parse(m1, state, hist)
            state = r1.engine_out['state']
            hist.append(m1)
            rows1 = build_bond_business_rows(r1.engine_out, message=m1, parser_trace=r1.parser_trace, fuzzy_service=es_svc)
            self.assertEqual(rows1[0]['intent_category'], '询价')
            self.assertEqual(rows1[0]['sub_intent'], '我方新增询价')
            self.assertEqual(rows1[0]['bond_name'], '25光创K1')
            self.assertEqual(rows1[0]['bond_code'], '259547.SH')
            self.assertEqual(rows1[0]['our_price'], 99.115)
            self.assertEqual(rows1[0]['our_price_form'], '净价')

            # 2) 只给简称不给代码 + 全价报价（全价102.83 / 83全价bid） -> 自动补全代码 "240210.IB"，报价形式="全价"
            m2 = _msg('bf-2', '24国开10 全价102.83 ofr 3000', 'received')
            r2 = emb.parse(m2, state, hist)
            state = r2.engine_out['state']
            hist.append(m2)
            rows2 = build_bond_business_rows(r2.engine_out, message=m2, parser_trace=r2.parser_trace, fuzzy_service=es_svc)
            self.assertEqual(len(rows2), 1)
            self.assertEqual(rows2[0]['bond_code'], '240210.IB')
            self.assertEqual(rows2[0]['bond_name'], '24国开10')
            # 有明确单边全价和量的对手报价进入本券协商，仅保留真实对手侧报价。
            self.assertEqual(rows2[0]['intent_category'], '询价')
            self.assertEqual(rows2[0]['counter_price_form'], '全价')
            self.assertEqual(rows2[0]['counter_price'], r2.engine_out['quote_results'][0]['fields']['full_price'])
            self.assertIsNone(rows2[0]['our_price'])
            self.assertEqual(r2.engine_out['message_analysis']['quote_scope'], 'directed')
            self.assertEqual(r2.engine_out['message_analysis']['target_inquiry_ids'], [rows2[0]['inquiry_id']])
            self.assertEqual(r2.engine_out['quote_results'][0]['fields']['full_price'], 102.83)

            m2b = _msg('bf-2b', '24国开10 83全价bid 3000', 'sent')
            r2b = emb.parse(m2b, state, hist)
            state = r2b.engine_out['state']
            hist.append(m2b)
            rows2b = build_bond_business_rows(r2b.engine_out, message=m2b, parser_trace=r2b.parser_trace, fuzzy_service=es_svc)
            self.assertEqual(len(rows2b), 1)
            self.assertEqual(rows2b[0]['our_price'], 102.83)
            self.assertEqual(rows2b[0]['our_price_form'], '全价')
            self.assertEqual(rows2b[0]['counter_price'], 102.83)
            self.assertEqual(rows2b[0]['counter_price_form'], '全价')

            # 3) 上下文尾数收益率："80 bid" 在 2.82% 行情上下文中仍为收益率 2.80%，绝不误判为净价/全价
            st2: dict = {}
            mq = _msg('bf-3a', '3.5Y 240210.IB 24国开10 --/2.82* --/5000 中债2.8100', 'received', conv_id='conv-sh')
            rq = emb.parse(mq, st2, [])
            st2 = rq.engine_out['state']
            mb = _msg('bf-3b', '24国开10 80 bid 5000', 'sent', conv_id='conv-sh')
            rb = emb.parse(mb, st2, [mq])
            st2 = rb.engine_out['state']
            rows_b = build_bond_business_rows(rb.engine_out, message=mb, parser_trace=rb.parser_trace, fuzzy_service=es_svc)
            self.assertEqual(rows_b[0]['our_price'], 2.80)
            self.assertEqual(rows_b[0]['our_price_form'], '收益率')
            inq_id = rows_b[0]['inquiry_id']
            self.assertTrue(inq_id.startswith('si-'))

            # 4) K5: 单发 "点" / "可以" -> 询价单变为待成交 (matched)，不直接出成交单
            mc = _msg('bf-3c', '点', 'received', conv_id='conv-sh')
            rc = emb.parse(mc, st2, [mq, mb])
            st2 = rc.engine_out['state']
            self.assertEqual(rc.engine_out['deal_results'], [])
            self.assertEqual(rc.engine_out['current_results'][0]['status'], 'matched')

            # 5) 正式成交单：全新独立 deal_id (bd-... != si-...) + 成交要素（去掉清算形式，清算日直接显示换算日期 12月10日 / 12月14日 / 当天计算T+1）
            md1 = _msg(
                'bf-3d',
                '【国利】1) 3.5Y 240210.IB 24国开10 2.39行权 5000 12.10+0 招银理财 出给 华夏理财',
                'received',
                conv_id='conv-sh',
            )
            rd1 = emb.parse(md1, st2, [mq, mb, mc])
            st2 = rd1.engine_out['state']
            rows_d1 = build_bond_business_rows(rd1.engine_out, message=md1, parser_trace=rd1.parser_trace, fuzzy_service=es_svc)
            deal_row1 = next(x for x in rows_d1 if x['intent_category'] == '成交')
            self.assertEqual(deal_row1['sub_intent'], '新增成交')
            self.assertTrue(deal_row1['deal_id'].startswith('bd-'))
            self.assertNotEqual(deal_row1['deal_id'], inq_id)
            self.assertEqual(deal_row1['our_direction'], 'bid')
            self.assertEqual(deal_row1['deal_price_display'], '2.39')
            self.assertEqual(deal_row1['deal_volume_wan'], 5000.0)
            self.assertEqual(deal_row1['counterparty_name'], '招银理财')
            self.assertEqual(deal_row1['exercise_type'], '行权')
            self.assertEqual(deal_row1['settlement_date'], '12月10日')
            self.assertNotIn('settlement_form', deal_row1)

            # 净价成交单特殊标注 "净价99.19" 与 T+1 按当天/消息日直接计算对应日期
            md2 = _msg(
                'bf-3e',
                '【平安】1) 3.5Y 259547.SH 25光创K1 净价99.19 2000 T+1 兴银理财 出给 华夏理财',
                'received',
                conv_id='conv-sh',
            )
            rd2 = emb.parse(md2, st2, [mq, mb, mc, md1])
            rows_d2 = build_bond_business_rows(rd2.engine_out, message=md2, parser_trace=rd2.parser_trace, fuzzy_service=es_svc)
            deal_row2 = next(x for x in rows_d2 if x['intent_category'] == '成交')
            self.assertEqual(deal_row2['deal_price_display'], '净价99.19')
            self.assertEqual(deal_row2['exercise_type'], '')
            self.assertEqual(deal_row2['settlement_date'], '12月11日')
            self.assertNotIn('settlement_form', deal_row2)

    def test_03_repo_parser_http_embedded_parity_deal_lifecycle_and_conflict_risk_flags(self) -> None:
        self.assertEqual(len(REPO_BUSINESS_COLUMNS), 19)
        pipe = RepoPipeline(llm_enabled=False, driver_mode='http')
        srv = RepoParserHTTPServer(('127.0.0.1', 0), make_repo_parser_handler(pipe))
        th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
        th.start()
        host, port = srv.server_address
        try:
            emb = EmbeddedRepoParserDriver(RepoPipeline(llm_enabled=False, driver_mode='embedded'))
            http_drv = HttpRepoParserDriver(f'http://{host}:{port}', fallback_embedded=emb)

            # Turn 1: 市场行情 (fast_path=True)
            m1 = _msg('rp-1', '7d 1.58 单笔5k起 押AAA存单或利率', 'received', conv_id='repo-c1')
            r1 = http_drv.parse(m1, {}, [])
            self.assertTrue(r1.parser_trace['fast_path'])
            self.assertEqual(r1.business_rows[0]['intent_category'], '行情')

            # Turn 2: 六要素齐全确认单 -> 同时签发全新独立成交ID (rd-... != i-...)，子意图=新增成交
            m2 = _msg('rp-2', '青禾稳健19号借7D，5000万，1.58%，发海岳信托锦程8号。', 'sent', conv_id='repo-c1')
            r2 = http_drv.parse(m2, r1.state, [m1])
            r2_emb = emb.parse(m2, r1.state, [m1])
            self.assertEqual(r2.result['deal_results'], r2_emb.result['deal_results'])
            self.assertEqual(len(r2.result['deal_results']), 1)
            deal_obj = r2.result['deal_results'][0]
            inq_id = r2.result['current_results'][0]['inquiry_id']
            self.assertTrue(inq_id.startswith('i-'))
            self.assertTrue(deal_obj['deal_id'].startswith('rd-'))
            self.assertNotEqual(deal_obj['deal_id'], inq_id)
            deal_biz = next(x for x in r2.business_rows if x['intent_category'] == '成交')
            self.assertEqual(deal_biz['sub_intent'], '新增成交')
            self.assertEqual(deal_biz['deal_rate_pct'], 1.58)
            self.assertEqual(deal_biz['deal_amount_wan'], 5000.0)

            # Turn 3: 修改已确认单利率 -> 同一 deal_id 版本递增，子意图=修改成交
            m3 = _msg('rp-3', '上面这笔利率改成1.55%，其他不动。', 'received', conv_id='repo-c1')
            r3 = http_drv.parse(m3, r2.state, [m1, m2])
            self.assertEqual(r3.result['deal_results'][0]['deal_id'], deal_obj['deal_id'])
            self.assertEqual(r3.result['deal_results'][0]['fields']['rate_pct'], 1.55)
            deal_biz3 = next(x for x in r3.business_rows if x['intent_category'] == '成交')
            self.assertEqual(deal_biz3['sub_intent'], '修改成交')

            # Turn 4: 撤单 -> 同一 deal_id 标记为撤销成交
            m4 = _msg('rp-4', '这笔先撤单不做了', 'sent', conv_id='repo-c1')
            r4 = http_drv.parse(m4, r3.state, [m1, m2, m3])
            deal_biz4 = next(x for x in r4.business_rows if x['intent_category'] == '成交')
            self.assertEqual(deal_biz4['sub_intent'], '撤销成交')

            # Turn 5: 大模型与规则冲突仲裁测试 —— 模型返回与规则冲突的利率 9.99%，必须保留规则值并打上风险标记！
            def _conflicting_llm(_message, _state, _history):
                return {
                    'events': [
                        {
                            'event_type': 'modify',
                            'target_inquiry_id': inq_id,
                            'rate_pct': 9.99,
                            'amount_wan': 5000.0,
                        }
                    ]
                }

            conflict_pipe = RepoPipeline(llm_enabled=True, llm_policy='assist', llm_client=_conflicting_llm)
            m5 = _msg('rp-5', '青禾稳健21号借7D 3000万 1.52% 发海岳信托锦程8号，另外看看跨月怎么说？', 'sent', conv_id='repo-c2')
            r5 = conflict_pipe.parse({'message': m5, 'state': {}, 'history': [], 'options': {'force_llm': True}})
            self.assertFalse(r5.parser_trace['fast_path'])
            # 确定性规则解析出的 1.52% 必须被保留，绝不被模型的 9.99% 污染
            self.assertEqual(r5.result['current_results'][0]['fields']['rate_pct'], 1.52)
            self.assertGreater(len(r5.review_flags), 0)
            self.assertTrue(any('CONFLICT' in f['code'] or f['code'] == 'LLM_DISAGREE' for f in r5.review_flags))
            self.assertTrue(any(r['risk_flags_text'] for r in r5.business_rows))
        finally:
            srv.shutdown()
            srv.server_close()

    def test_04_receiver_dual_parser_parallel_ordering_mq_outbox_and_ui_risk_cards(self) -> None:
        with patch.dict(os.environ, {'MSG_RECEIVER_PUBLIC_ONLY': '0'}):
            with tempfile.TemporaryDirectory() as tmp:
                db_path = Path(tmp) / 'dual_mq.sqlite3'
                store = UnifiedRelationalStore.from_sqlite(db_path)
                hub = SessionEngineHub(
                    db_store=store,
                    spot_engine_driver='bond_parser',
                    repo_engine_driver='repo_parser',
                    journal_path=Path(tmp) / 'j.jsonl',
                    max_workers=6,
                )
                srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub))
                th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.05}, daemon=True)
                th.start()
                try:
                    # 多会话并行投递（2 个现券会话 + 2 个资金会话），每个会话内部严格按顺序演进到成交
                    sessions_plan = [
                        (
                            'spot_bond',
                            '华夏现券A-国利',
                            [
                                ('received', '3.5Y 240210.IB 24国开10 --/2.15* --/5000 中债2.1400'),
                                ('sent', '24国开10 2.15 bid 3000'),
                                ('received', '【国利】1) 3.5Y 240210.IB 24国开10 2.15 3000 12.10+0 招银理财 出给 华夏理财'),
                            ],
                        ),
                        (
                            'spot_bond',
                            '华夏现券B-平安',
                            [
                                ('sent', '259547.SH 25光创K1 2.23 bid 2000'),
                                ('received', '2.23 ofr 2000 可以'),
                                ('received', '【平安】1) 2.5Y 259547.SH 25光创K1 2.23 2000 T+1 兴银理财 出给 华夏理财'),
                            ],
                        ),
                        (
                            'money_market',
                            '华夏资金A-股份行',
                            [
                                ('received', '7d 1.56 单笔3000万起 押利率'),
                                ('sent', '青禾稳健19号借7D，5000万，1.56%，发海岳信托锦程8号。'),
                            ],
                        ),
                        (
                            'money_market',
                            '华夏资金B-城商行',
                            [
                                ('sent', '如意宝1号出14D，8000万，1.65%，发华泰鸿利3号。'),
                                ('received', '好的成交'),
                            ],
                        ),
                    ]

                    def _run_one_session(plan_item):
                        dom, sid, turns_spec = plan_item
                        our_p, peer_p = sid.split('-', 1)
                        out_turns = []
                        for dir_s, txt in turns_spec:
                            out_turns.append(
                                hub.parse_message({
                                    'domain': dom,
                                    'session_id': sid,
                                    'our_party': our_p,
                                    'counterparty': peer_p,
                                    'message_direction': dir_s,
                                    'raw_text': txt,
                                })
                            )
                        return dom, sid, out_turns

                    with ThreadPoolExecutor(max_workers=4) as pool:
                        results = list(pool.map(_run_one_session, sessions_plan))

                    for dom, sid, out_turns in results:
                        # 严格会话内保序 turn_no == 1, 2, ...
                        self.assertEqual([t['turn_no'] for t in out_turns], list(range(1, len(out_turns) + 1)))
                        last_t = out_turns[-1]
                        self.assertTrue(last_t['mq_event_id'].startswith('mq-'))
                        self.assertIn('parser', last_t)
                        self.assertTrue(len(last_t['business_rows']) >= 1)
                        deals = last_t['engine_result'].get('deal_results') or []
                        self.assertEqual(len(deals), 1, f'{dom}/{sid} expected 1 deal')
                        expected_prefix = 'bd-' if dom == 'spot_bond' else 'rd-'
                        self.assertTrue(deals[0]['deal_id'].startswith(expected_prefix))
                        self.assertNotEqual(deals[0]['deal_id'], deals[0].get('inquiry_id'))

                    # 验证 K5 数据库落表约束：询价单 is_deal 恒为 0，仅独立成交单 bd-... / rd-... 的 is_deal 为 1
                    all_deals_db = store.query_inquiries(is_deal=True, limit=50)['items']
                    all_inqs_db = store.query_inquiries(is_deal=False, limit=50)['items']
                    self.assertEqual(len(all_deals_db), 4)
                    for d_row in all_deals_db:
                        self.assertTrue(d_row['inquiry_id'].startswith(('bd-', 'rd-')))
                    for i_row in all_inqs_db:
                        self.assertTrue(i_row['inquiry_id'].startswith(('si-', 'i-')))

                    # 验证 MQ 暂存队列 (hx_mq_outbox) 已完整写入现券与资金两条 Topic
                    bond_mq = hub.mq_publisher.list_staged(topic='huaxia.parse.bond', limit=50)
                    repo_mq = hub.mq_publisher.list_staged(topic='huaxia.parse.repo', limit=50)
                    self.assertEqual(len(bond_mq), 6)
                    self.assertEqual(len(repo_mq), 4)
                    self.assertEqual(bond_mq[0]['payload']['schema_version'], 'mq-staging-1.0')
                    self.assertIn('business_rows', bond_mq[0]['payload'])

                    # 验证异步风险标记回写与数据库重载恢复
                    sample_turn = results[0][2][1]
                    sample_mid = sample_turn['message']['message_id']
                    sample_ep = sample_turn['session_epoch']
                    store.update_review_flags(
                        domain='spot_bond',
                        session_id='华夏现券A-国利',
                        session_epoch=sample_ep,
                        message_id=sample_mid,
                        flags=[{'source': 'F-D', 'code': 'LLM_DISAGREE', 'field': 'yield_pct', 'rule_value': 2.15, 'suspected_value': 2.51, 'reason': '模型复核分歧'}],
                        status='flagged',
                    )
                    reloaded = store.load_session('spot_bond', '华夏现券A-国利')
                    self.assertIsNotNone(reloaded)
                    reloaded_t2 = reloaded['turns'][1]
                    self.assertEqual(reloaded_t2['risk_flags'][0]['code'], 'LLM_DISAGREE')
                    self.assertIn('LLM_DISAGREE(yield_pct)', reloaded_t2['business_rows'][0]['risk_flags_text'])
                finally:
                    srv.shutdown()
                    srv.server_close()
                    hub.close()

        # 静态检查两个前端入口文件均包含风险告警卡、资金独立成交卡与业务精简要素卡，且资金区不混入现券三路接口文案
        for ui_rel in ('huaxia/tester_ui.html', 'frontend/index.html'):
            html = (ROOT / ui_rel).read_text(encoding='utf-8')
            for req_id in ('spot-risk-card', 'spot-biz-card', 'mm-risk-card', 'mm-deal-card', 'mm-biz-card'):
                self.assertIn(f'id="{req_id}"', html, f'{ui_rel} missing #{req_id}')
            mm_idx = html.index('id="money-inspector-group"')
            es_idx = html.index('id="es-workspace"')
            self.assertNotIn('询价接口', html[mm_idx:es_idx], f'{ui_rel} leaked spot route label into money group')

    def test_05_multi_collector_concurrent_post_and_master_parser_router(self) -> None:
        """验证多采集端同时 POST 到 msg_receiver，经总控 ParserMasterRouter 裁决分发至 bond_parser 或 repo_parser。"""
        import hashlib
        import hmac
        import urllib.error
        import urllib.request
        from huaxia.msg_receiver_service import MsgReceiverHTTPServer, SessionEngineHub, make_receiver_handler
        from huaxia.parser_router import ParserMasterRouter
        from huaxia.persistence import UnifiedRelationalStore

        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {
                    'MSG_RECEIVER_PUBLIC_ONLY': '0',
                    'IM_REORDER_WINDOW_MS': '0',
                },
                clear=False,
            ):
                store = UnifiedRelationalStore.from_sqlite(Path(tmp) / 'multi_collector.sqlite3')
                router = ParserMasterRouter(
                    default_parser='bond_parser',
                    collector_routes={
                        'im-bond-*': 'bond_parser',
                        'im-repo-*': 'repo_parser',
                        'im-mixed-01': 'auto',
                    },
                    collector_api_keys={
                        'im-bond-01': 'bond-collector-key-1',
                        'im-mixed-01': 'mixed-collector-key-1',
                    },
                    collector_post_secrets={
                        'im-repo-01': 'repo-collector-hmac-secret',
                    },
                )
                hub = SessionEngineHub(
                    db_store=store,
                    spot_engine_driver='bond_parser',
                    repo_engine_driver='repo_parser',
                    parser_router=router,
                    llm_enabled=False,
                    max_workers=6,
                )
                srv = MsgReceiverHTTPServer(('127.0.0.1', 0), make_receiver_handler(hub, api_token='admin-master-key'))
                th = threading.Thread(target=srv.serve_forever, kwargs={'poll_interval': 0.02}, daemon=True)
                th.start()
                host, port = srv.server_address
                base = f'http://{host}:{port}'
                opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

                def _http_call(method: str, path: str, body=None, headers: dict | None = None) -> tuple[int, dict]:
                    raw_b = json.dumps(body, ensure_ascii=False).encode('utf-8') if isinstance(body, dict) else body
                    hdrs = {'Accept': 'application/json'}
                    if raw_b is not None:
                        hdrs['Content-Type'] = 'application/json'
                    if headers:
                        hdrs.update(headers)
                    req = urllib.request.Request(base + path, data=raw_b, headers=hdrs, method=method)
                    try:
                        with opener.open(req, timeout=15) as resp:
                            return resp.status, json.loads(resp.read().decode('utf-8'))
                    except urllib.error.HTTPError as he:
                        with he:
                            return he.code, json.loads(he.read().decode('utf-8'))

                def _im_ev(self_id: str, peer_id: str, mid: str, seq: int, text: str, *, sent: bool = False, group_id: str | None = None, group_name: str | None = None) -> dict:
                    ev = {
                        'post_type': 'message_sent' if sent else 'message',
                        'message_type': 'group' if group_id else 'private',
                        'self_id': self_id,
                        'user_id': self_id if sent else peer_id,
                        'message_id': mid,
                        'time': 1796870000 + seq * 2,
                        'message_seq': seq,
                        'message': [{'type': 'text', 'data': {'text': text}}],
                    }
                    if group_id:
                        ev['group_id'] = group_id
                        if group_name:
                            ev['group_name'] = group_name
                    elif sent:
                        ev['target_id'] = peer_id
                    return ev

                try:
                    # 1) 防伪造校验：持 im-bond-01 密钥但声称 X-Huaxia-Collector-Id: im-repo-01 必须拦截返回 403
                    spoof_ev = _im_ev('10001', '20001', 'sp-1', 1, '240210.IB 24国开10 2.05 bid 3000', sent=True)
                    st_sp, obj_sp = _http_call(
                        'POST',
                        '/v1/messages',
                        spoof_ev,
                        headers={'Authorization': 'Bearer bond-collector-key-1', 'X-Huaxia-Collector-Id': 'im-repo-01'},
                    )
                    self.assertEqual(st_sp, 403)
                    self.assertEqual(obj_sp.get('error'), 'COLLECTOR_ID_MISMATCH')

                    # 2) 多采集端并发同时 POST 到行内 msg_receiver：
                    #    - 采集端1 (im-bond-01, L2 绑定 bond_parser)
                    #    - 采集端2 (im-repo-01, HMAC 签名鉴权, L2 绑定 repo_parser)
                    #    - 采集端3 (im-mixed-01, auto 混业采集端：走 L4 群名规则 + L6 内容特征 + L5 会话粘性)
                    def _run_collector_bond():
                        ev1 = _im_ev('10001', '20001', 'cb-1', 1, '240210.IB 24国开10 2.05 ofr 3000', sent=False)
                        c1, a1 = _http_call('POST', '/v1/messages', ev1, headers={'Authorization': 'Bearer bond-collector-key-1'})
                        self.assertEqual((c1, a1['target_parser'], a1['route_decision']['matched_layer']), (200, 'bond_parser', 'L2_COLLECTOR'))

                    def _run_collector_repo_signed():
                        ev_r = _im_ev('20001', '30001', 'cr-1', 1, '青禾稳健19号借7D 5000万 1.55% 发海岳信托锦程8号', sent=True)
                        raw_r = json.dumps(ev_r, ensure_ascii=False).encode('utf-8')
                        sig_r = 'sha1=' + hmac.new(b'repo-collector-hmac-secret', raw_r, hashlib.sha1).hexdigest()
                        cr, ar = _http_call('POST', '/v1/messages', raw_r, headers={'X-Signature': sig_r, 'X-Huaxia-Collector-Id': 'im-repo-01'})
                        self.assertEqual((cr, ar['target_parser'], ar['route_decision']['matched_layer']), (200, 'repo_parser', 'L2_COLLECTOR'))

                    def _run_collector_mixed():
                        hdr_m = {'Authorization': 'Bearer mixed-collector-key-1'}
                        # 3a) L4 群名规则命中：“同业资金回购群” -> repo_parser
                        ev_g = _im_ev('30001', '9001', 'cm-g1', 1, '有5000万出吗', sent=True, group_id='g-8801', group_name='同业资金回购群')
                        cg, ag = _http_call('POST', '/v1/messages', ev_g, headers=hdr_m)
                        self.assertEqual((cg, ag['target_parser'], ag['route_decision']['matched_layer']), (200, 'repo_parser', 'L4_CHANNEL_RULE'))

                        # 3b) 混业私聊会话 A：首轮靠 L6 内容识别为资金 -> repo_parser，次轮发含券码的押券清单 + 第三轮短句“好的成交”靠 L5 会话粘性稳定留在 repo_parser！
                        m_hdr_cnt = []
                        for seq_n, (sent_f, txt_m) in enumerate(
                            [
                                (True, '汇盈2号 借7天 5000万 1.52% 押信用债，发海岳信托锦程8号'),
                                (True, '券清单\n1105001.IB\n1680102.IB'),
                                (False, '1105001.IB 11工行01 95折 通过\n好的成交'),
                            ],
                            1,
                        ):
                            ev_m = _im_ev('30001', 'peer-repo-77', f'cm-r{seq_n}', seq_n, txt_m, sent=sent_f)
                            cm, am = _http_call('POST', '/v1/messages', ev_m, headers=hdr_m)
                            self.assertEqual(cm, 200)
                            m_hdr_cnt.append((am['target_parser'], am['route_decision']['matched_layer']))
                            # 立即排空保证下一轮看到已持久化会话状态以验证 L5 粘性
                            hub.drain_async_queues(max_items=20)
                        self.assertEqual(m_hdr_cnt[0], ('repo_parser', 'L6_CONTENT_CLASSIFIER'))
                        self.assertEqual(m_hdr_cnt[1], ('repo_parser', 'L5_SESSION_STICKY'))
                        self.assertEqual(m_hdr_cnt[2], ('repo_parser', 'L5_SESSION_STICKY'))

                        # 3c) 混业私聊会话 B：首轮靠 L6 内容识别为现券 -> bond_parser，后两轮“给我吧”+“done”靠 L5 会话粘性留在 bond_parser！
                        b_layers = []
                        for seq_n, (sent_f, txt_b) in enumerate(
                            [
                                (False, '240210.IB 24国开10 2.05 ofr 3000'),
                                (True, '2.05给我吧'),
                                (False, 'done'),
                            ],
                            1,
                        ):
                            ev_b = _im_ev('30001', 'peer-bond-88', f'cm-b{seq_n}', seq_n, txt_b, sent=sent_f)
                            cb, ab = _http_call('POST', '/v1/messages', ev_b, headers=hdr_m)
                            self.assertEqual(cb, 200)
                            b_layers.append((ab['target_parser'], ab['route_decision']['matched_layer']))
                            hub.drain_async_queues(max_items=20)
                        self.assertEqual(b_layers[0], ('bond_parser', 'L6_CONTENT_CLASSIFIER'))
                        self.assertEqual(b_layers[1], ('bond_parser', 'L5_SESSION_STICKY'))
                        self.assertEqual(b_layers[2], ('bond_parser', 'L5_SESSION_STICKY'))

                    workers = [
                        threading.Thread(target=_run_collector_bond),
                        threading.Thread(target=_run_collector_repo_signed),
                        threading.Thread(target=_run_collector_mixed),
                    ]
                    for w in workers:
                        w.start()
                    for w in workers:
                        w.join(timeout=20)
                    hub.drain_async_queues(max_items=50)

                    # 3) 验证统一采集端网关 POST /v1/collectors/messages 支持单次混合消息自动分流到 bond_parser 与 repo_parser
                    adm_hdr = {'Authorization': 'Bearer admin-master-key'}
                    c_code, c_res = _http_call(
                        'POST',
                        '/v1/collectors/messages',
                        {
                            'collector_id': 'gateway-mixed-02',
                            'messages': [
                                {
                                    'our_party': '混合席位X',
                                    'counterparty': '经纪商甲',
                                    'role': 'sent',
                                    'raw_text': '259547.SH 25光创K1 2.23 bid 3000',
                                },
                                {
                                    'our_party': '混合席位X',
                                    'counterparty': '股份行乙',
                                    'role': 'sent',
                                    'raw_text': '青禾稳健19号出14D 8000万 1.62% 押利率债',
                                },
                            ],
                        },
                        headers=adm_hdr,
                    )
                    self.assertEqual(c_code, 200)
                    self.assertEqual(c_res['summary'], {'bond_parser_count': 1, 'repo_parser_count': 1})
                    self.assertEqual(c_res['results'][0]['target_parser'], 'bond_parser')
                    self.assertEqual(c_res['results'][1]['target_parser'], 'repo_parser')

                    # 4) 验证在线热更新路由配置与干跑试算接口 /v1/router/config + /v1/router/decide + /v1/collectors
                    u_code, _ = _http_call(
                        'POST',
                        '/v1/router/config',
                        {'account_routes': {'vip-repo-seat': 'repo_parser'}},
                        headers=adm_hdr,
                    )
                    self.assertEqual(u_code, 200)
                    d_code, d_res = _http_call(
                        'POST',
                        '/v1/router/decide',
                        {'account_id': 'vip-repo-seat', 'raw_text': '在吗'},
                        headers=adm_hdr,
                    )
                    self.assertEqual((d_code, d_res['target_parser'], d_res['matched_layer']), (200, 'repo_parser', 'L3_ACCOUNT'))

                    col_code, col_snap = _http_call('GET', '/v1/collectors', headers=adm_hdr)
                    self.assertEqual(col_code, 200)
                    by_cid = {c['collector_id']: c for c in col_snap['active_collectors']}
                    self.assertEqual(by_cid['im-bond-01']['bond_parser_count'], 1)
                    self.assertEqual(by_cid['im-repo-01']['repo_parser_count'], 1)
                    self.assertEqual(by_cid['im-mixed-01']['repo_parser_count'], 4)
                    self.assertEqual(by_cid['im-mixed-01']['bond_parser_count'], 3)
                    self.assertEqual(by_cid['gateway-mixed-02']['bond_parser_count'], 1)
                    self.assertEqual(by_cid['gateway-mixed-02']['repo_parser_count'], 1)

                    # 5) 验证混业采集端下的现券会话与资金会话分别生成独立 bd-... 与 rd-... 成交单且入队各自 MQ Topic
                    repo_sess = hub.get_session_detail('money_market', '30001:private:peer-repo-77')
                    bond_sess = hub.get_session_detail('spot_bond', '30001:private:peer-bond-88')
                    self.assertIsNotNone(repo_sess)
                    self.assertIsNotNone(bond_sess)
                    repo_deals = repo_sess['turns'][-1]['engine_result']['deal_results']
                    bond_deals = bond_sess['turns'][-1]['engine_result']['deal_results']
                    self.assertTrue(repo_deals[0]['deal_id'].startswith('rd-'))
                    self.assertTrue(bond_deals[0]['deal_id'].startswith('bd-'))

                    mq_all = hub.mq_publisher.list_staged(limit=50)
                    self.assertTrue(any(x['payload'].get('collector_id') == 'im-mixed-01' and x['topic'] == 'huaxia.parse.repo' for x in mq_all))
                    self.assertTrue(any(x['payload'].get('collector_id') == 'im-mixed-01' and x['topic'] == 'huaxia.parse.bond' for x in mq_all))
                finally:
                    srv.shutdown()
                    srv.server_close()
                    hub.close()

    def test_06_formatted_quote_non_deal_strict_exercise_settlement_and_multi_bond_split(self) -> None:
        """专项测试：
        1. 任何贴格式化行情报价的消息绝不可能是成交（含尾随『市场成交 2.30』『1.84成交，你Ofr1.79』『最新成交 2.15』『done』等）；
        2. done 后绝不直接默认赋值『非行权』，严格依据格式化成交要素或有效报价自身是否含『行权』字样标行权；
        3. 清算形式字段去掉，清算日取当天日期计算 T+0 / T+1 / T+x / +0 / +1 / 明天+0，并兼容 12.13+1 -> 12月14日；
        4. 多券一次性询价、同券多档阶梯询价、连续多条单券行情后『这三个都点一下』拆分多条询价，且模糊补全不跨期次乱填错码。
        """
        from datetime import datetime, timedelta

        emb = EmbeddedBondParserDriver(BondPipeline(ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})))

        # === A. 格式化行情 + "市场成交 2.30" / "1.84成交，你Ofr1.79" / "最新成交" / "done" 绝不判定为成交 ===
        st_a: dict = {}
        hist_a: list[dict] = []
        m_zs = {
            'message_id': 'fq-1',
            'conversation_id': 'conv-fq',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': (
                '3.81Y  032481013.IB  24舟山交投PPN003  --/2.26*  --/2000  AA+  票面: 2.39  '
                '中债估值: 2.3245  中证估值: 2.3194  发行量: 8亿  到期日: 2029-09-26  浙江省  上田  私募债\n'
                '市场成交 2.30'
            ),
        }
        r_zs = emb.parse(m_zs, st_a, hist_a)
        st_a = r_zs.engine_out['state']
        hist_a.append(m_zs)
        self.assertEqual(r_zs.engine_out['deal_results'], [])
        rows_zs = build_bond_business_rows(r_zs.engine_out, message=m_zs, parser_trace=r_zs.parser_trace)
        self.assertEqual(len(rows_zs), 1)
        self.assertEqual(rows_zs[0]['intent_category'], '行情')
        self.assertEqual(rows_zs[0]['bond_name'], '24舟山交投PPN003')
        self.assertEqual(rows_zs[0]['bond_code'], '032481013.IB')
        self.assertEqual(rows_zs[0]['our_price'], None)
        self.assertEqual(rows_zs[0]['counter_price'], 2.3)
        self.assertEqual(rows_zs[0]['counter_volume_wan'], 2000.0)

        m_wf = {
            'message_id': 'fq-2',
            'conversation_id': 'conv-fq',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': (
                '69D(休1)  23武发02  251959.SH  私募债  -- / 1.8319*  --  AA+  票面:5.42  '
                '中债估值:1.8319  久期:0.1973  发行量:8.80亿  到期日:2026-01-11  福建 【国利】\n'
                '1.84成交，你Ofr1.79'
            ),
        }
        r_wf = emb.parse(m_wf, st_a, hist_a)
        st_a = r_wf.engine_out['state']
        hist_a.append(m_wf)
        self.assertEqual(r_wf.engine_out['deal_results'], [])
        rows_wf = build_bond_business_rows(r_wf.engine_out, message=m_wf, parser_trace=r_wf.parser_trace)
        self.assertTrue(all(x['intent_category'] != '成交' for x in rows_wf))
        self.assertEqual(rows_wf[0]['intent_category'], '询价')

        for idx_ref, tail_txt in enumerate(('最新成交 2.15', '昨日成交: 2.20%', '成交在 2.28', 'done'), start=3):
            m_var = {
                'message_id': f'fq-{idx_ref}',
                'conversation_id': f'conv-fq-{idx_ref}',
                'message_direction': 'received',
                'message_time': None,
                'raw_text': (
                    '2.50Y  102580001.IB  25测试城投MTN001  --/2.12*  --/3000  AAA  票面:2.40  中债估值:2.1400\n'
                    + tail_txt
                ),
            }
            r_var = emb.parse(m_var, {}, [])
            self.assertEqual(r_var.engine_out['deal_results'], [], f'tail={tail_txt} falsely emitted deal')
            b_var = build_bond_business_rows(r_var.engine_out, message=m_var, parser_trace=r_var.parser_trace)
            self.assertTrue(all(x['intent_category'] != '成交' for x in b_var))

        # === B. done 后行权字段不默认赋为 "非行权"，严格看格式化成交要素/有效报价是否有 "行权" 字样 ===
        st_b: dict = {}
        hist_b: list[dict] = []
        # 1) 报价无 "行权" 字样 -> 口头 done 后 exercise_type 为空字符串 ''（绝不能填 '非行权'），后续正式成交单含 '2.23行权' 才标 '行权'
        b_m1 = {
            'message_id': 'ex-1',
            'conversation_id': 'conv-ex',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': (
                '4.44Y+N  242580017.IB  25农行永续债01BC  AAA  2.23/2.23  --*+--*/2000\n'
                '中债估值:2.2449  票面：2.00  发行量:500亿  到期日:2030-05-29  北京  平安\n给你 2k'
            ),
        }
        b_r1 = emb.parse(b_m1, st_b, hist_b)
        st_b = b_r1.engine_out['state']
        hist_b.append(b_m1)

        b_m2 = {'message_id': 'ex-2', 'conversation_id': 'conv-ex', 'message_direction': 'sent', 'message_time': None, 'raw_text': '23来2k'}
        b_r2 = emb.parse(b_m2, st_b, hist_b)
        st_b = b_r2.engine_out['state']
        hist_b.append(b_m2)

        b_m3 = {'message_id': 'ex-3', 'conversation_id': 'conv-ex', 'message_direction': 'received', 'message_time': None, 'raw_text': 'done'}
        b_r3 = emb.parse(b_m3, st_b, hist_b)
        st_b = b_r3.engine_out['state']
        hist_b.append(b_m3)
        rows_done = build_bond_business_rows(b_r3.engine_out, message=b_m3, parser_trace=b_r3.parser_trace)
        self.assertEqual(len(rows_done), 1)
        self.assertEqual(rows_done[0]['intent_category'], '成交')
        self.assertEqual(rows_done[0]['exercise_type'], '')
        # 到期日 2030-05-29 绝不得被误抽为清算日
        self.assertEqual(rows_done[0]['settlement_date'], '')

        b_m4 = {
            'message_id': 'ex-4',
            'conversation_id': 'conv-ex',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': '【平安】1) 4.44Y + N  242580017  25农行永续债01BC  2.23行权  2000  12.13+1 兴银理财 出给 中国',
        }
        b_r4 = emb.parse(b_m4, st_b, hist_b)
        rows_ticket_ex = build_bond_business_rows(b_r4.engine_out, message=b_m4, parser_trace=b_r4.parser_trace)
        self.assertEqual(rows_ticket_ex[0]['exercise_type'], '行权')
        self.assertEqual(rows_ticket_ex[0]['settlement_date'], '12月14日')

        # 2) 空缺侧 "--(* 行权)/3000(*)" 不得误判为有效报价含行权
        m_empty_ex = {
            'message_id': 'ex-5',
            'conversation_id': 'conv-ex2',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': '2.96Y+5Y  232380076.IB  23建行二级资本债03A  公募  1.98*/1.98*  --(* 行权)/3000(*)  AAA  昨日中债 1.9750/2.3833 行权/到期',
        }
        r_empty_ex = emb.parse(m_empty_ex, {}, [])
        rows_empty_ex = build_bond_business_rows(r_empty_ex.engine_out, message=m_empty_ex, parser_trace=r_empty_ex.parser_trace)
        self.assertEqual(rows_empty_ex[0]['exercise_type'], '')

        # === C. 清算日按当天自然日计算 T+0 / T+1 / T+x / +0 / +1 / 明天+0 及 12.13+1 -> 12月14日 ===
        today_dt = datetime.now().date()
        fmt_md = lambda d: f'{d.month}月{d.day}日'
        settlement_cases = [
            ('T+0', fmt_md(today_dt)),
            ('+0', fmt_md(today_dt)),
            ('T+1', fmt_md(today_dt + timedelta(days=1))),
            ('+1', fmt_md(today_dt + timedelta(days=1))),
            ('明天+0', fmt_md(today_dt + timedelta(days=1))),
            ('T+3', fmt_md(today_dt + timedelta(days=3))),
            ('12.13+1', '12月14日'),
            ('12.10+0', '12月10日'),
            ('12.03交易所', '12月3日'),
        ]
        for idx_s, (s_tok, exp_cn) in enumerate(settlement_cases, start=1):
            m_st = {
                'message_id': f'st-{idx_s}',
                'conversation_id': f'conv-st-{idx_s}',
                'message_direction': 'received',
                'message_time': None,  # 无消息时间时严格取当天日期计算
                'raw_text': f'【国利】1) 2.5Y 102480425.IB 24长沙经开MTN001 1.70 3000 {s_tok} 招银理财 出给 华夏理财',
            }
            r_st = emb.parse(m_st, {}, [])
            rows_st = build_bond_business_rows(r_st.engine_out, message=m_st, parser_trace=r_st.parser_trace)
            self.assertEqual(rows_st[0]['settlement_date'], exp_cn, f'{s_tok} -> got {rows_st[0]["settlement_date"]}, expected {exp_cn}')
            self.assertEqual(rows_st[0]['exercise_type'], '')
            self.assertNotIn('settlement_form', rows_st[0])

        # === D. 多券询价拆分、同券多档阶梯询价拆分、连续多单券行情批量点单拆分及跨期次模糊补全防串码 ===
        with tempfile.TemporaryDirectory() as tmp:
            es_guard = EsFuzzyService(storage_path=Path(tmp) / 'es_guard.json', preserve_existing=True)
            es_guard.sync_files_payload(
                [
                    {
                        'filename': 'hx_yingmi_bond_es_sync_20261210.txt',
                        # 故意只放不同期次/不同年份的相似券，验证不会把 25富春湾PPN001 误补全成 25富春湾PPN002 的代码
                        'content': (
                            '2025年富春湾第二期定向工具,25富春湾PPN002,032580101,IB\n'
                            '2025年民生银行二级资本债02,25民生银行二级资本债02,232580019,IB\n'
                        ),
                    }
                ],
                replace_type=False,
                push_remote=False,
            )
            m_multi = {
                'message_id': 'mb-1',
                'conversation_id': 'conv-mb1',
                'message_direction': 'sent',
                'message_time': None,
                'raw_text': 'ofr \n25富春湾PPN001\n25民生银行二级资本债01',
            }
            r_multi = emb.parse(m_multi, {}, [])
            rows_multi = build_bond_business_rows(r_multi.engine_out, message=m_multi, parser_trace=r_multi.parser_trace, fuzzy_service=es_guard)
            self.assertEqual(len(rows_multi), 2)
            self.assertEqual([x['bond_name'] for x in rows_multi], ['25富春湾PPN001', '25民生银行二级资本债01'])
            self.assertEqual([x['bond_code'] for x in rows_multi], ['', ''])

        # 同券 3 档阶梯 bid 询价拆分为 3 条独立询价
        m_ladder = {
            'message_id': 'mb-2',
            'conversation_id': 'conv-mb2',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': (
                '242580035.IB 25中行永续债02BC 2.255% bid1000\n'
                '242580035.IB 25中行永续债02BC 2.27% bid4000\n'
                '242580035.IB 25中行永续债02BC 2.28%bid买入2000'
            ),
        }
        r_ladder = emb.parse(m_ladder, {}, [])
        rows_ladder = build_bond_business_rows(r_ladder.engine_out, message=m_ladder, parser_trace=r_ladder.parser_trace)
        self.assertEqual(len(rows_ladder), 3)
        self.assertEqual([x['our_price'] for x in rows_ladder], [2.255, 2.27, 2.28])
        self.assertEqual([x['our_volume_wan'] for x in rows_ladder], [1000.0, 4000.0, 2000.0])

        # 连续发送 3 条单券格式化行情后发送 "这三个都点一下" -> 拆分为 3 条独立新增询价
        st_bt: dict = {}
        hist_bt: list[dict] = []
        for idx_q, q_raw in enumerate(
            [
                '1.83Y+NY(休1) 22农行永续债02 092280086.IB 中债估值:1.7934 / 2.3169 发行量:300.00亿 行权日:2027-09-05',
                '1.39Y+5.00Y(休1) 2220030.IB 22重庆银行二级（免） 公募 --/1.7900 --/6000(* 行权) 票面3.73% 中债1.7802/2.4767 AAA/AAA 余额50.00亿',
                '1.30Y+N 092280003.IB 22中国信达债01（免） 公募 1.9000/1.8800 --(* 行权)/--(* 行权) 票面4.33% 中债1.9054/2.4624 AAA/AAA 余额120.00亿',
            ],
            start=1,
        ):
            mq_i = {'message_id': f'bt-{idx_q}', 'conversation_id': 'conv-bt', 'message_direction': 'sent', 'message_time': None, 'raw_text': q_raw}
            rq_i = emb.parse(mq_i, st_bt, hist_bt)
            st_bt = rq_i.engine_out['state']
            hist_bt.append(mq_i)
            # 我方只贴纯结构化行情：不填我方或对手方报价/报量/方向
            rows_qi = build_bond_business_rows(rq_i.engine_out, message=mq_i, parser_trace=rq_i.parser_trace)
            self.assertEqual(rows_qi[0]['intent_category'], '券信息')
            self.assertEqual(rq_i.engine_out['message_intents'], ['BOND_INFO'])
            self.assertEqual(rq_i.engine_out['quote_results'], [])
            self.assertEqual(rq_i.engine_out['state']['quotes'], [])
            self.assertEqual(len(rq_i.engine_out['message_analysis']['bond_mentions']), 1)
            self.assertTrue(rows_qi[0]['bond_code'] or rows_qi[0]['bond_name'])
            self.assertIsNone(rows_qi[0]['counter_volume_wan'])

            incoming = {**mq_i, 'message_direction': 'received'}
            received = emb.parse(incoming, {}, [])
            market = build_bond_business_rows(received.engine_out, message=incoming, parser_trace=received.parser_trace)
            self.assertEqual(market[0]['intent_category'], '行情')
            self.assertEqual(len(received.engine_out['quote_results']), 1)
            self.assertEqual(market[0]['bond_code'], rows_qi[0]['bond_code'])
            self.assertEqual(market[0]['bond_name'], rows_qi[0]['bond_name'])
            self.assertEqual(rows_qi[0]['our_direction'], '')
            self.assertIsNone(rows_qi[0]['our_price'])
            self.assertIsNone(rows_qi[0]['our_volume_wan'])
            self.assertIsNone(rows_qi[0]['counter_price'])
        m_take3 = {'message_id': 'bt-4', 'conversation_id': 'conv-bt', 'message_direction': 'sent', 'message_time': None, 'raw_text': '这三个都点一下\n~~~~'}
        r_take3 = emb.parse(m_take3, st_bt, hist_bt)
        rows_take3 = build_bond_business_rows(r_take3.engine_out, message=m_take3, parser_trace=r_take3.parser_trace)
        self.assertEqual(len(rows_take3), 3)
        self.assertTrue(all(x['intent_category'] == '询价' for x in rows_take3))

        # === E. 纯图片占位符 [/pic/74b89e1183ef72603d0f33f557135437.png] 绝不得误识别为假券/方向/报量 ===
        m_pic = {
            'message_id': 'pic-1',
            'conversation_id': 'conv-pic',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': '[/pic/74b89e1183ef72603d0f33f557135437.png]',
        }
        r_pic = emb.parse(m_pic, {}, [])
        self.assertEqual(r_pic.engine_out['quote_results'], [])
        self.assertEqual(r_pic.engine_out['deal_results'], [])
        self.assertEqual(r_pic.engine_out['current_results'], [])
        self.assertEqual(build_bond_business_rows(r_pic.engine_out, message=m_pic, parser_trace=r_pic.parser_trace), [])

        # === F. 纯开场行情留空量价方向，紧跟动作词（如『给我吧』）承接行情升级为询价；询价进行中同券行情归类为询价并更新对手价 ===
        m_xt = {
            'message_id': 'xt-1',
            'conversation_id': 'conv-xt',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': '信唐 4) 3.74Y  102483880.IB  24上饶国资MTN001  2.56   2000 出',
        }
        r_xt = emb.parse(m_xt, {}, [])
        rows_xt = build_bond_business_rows(r_xt.engine_out, message=m_xt, parser_trace=r_xt.parser_trace)
        # 2026-12-11 裁决单事项 2（S2，按建议 A）：对手单券单行「价 量 出」是冲着我方的定向报价（FR-06.1），
        # 直接建询价：对手出 -> 我方 bid；对手价量照写 2.56/2000；我方价量留空（R98 标注方向同步改为 bid）。
        # 旧断言（只记行情、不建单、对手价量为空）按裁决作废。
        self.assertEqual(rows_xt[0]['intent_category'], '询价')
        self.assertEqual(rows_xt[0]['our_direction'], 'bid')
        self.assertIsNone(rows_xt[0]['our_price'])
        self.assertIsNone(rows_xt[0]['our_volume_wan'])
        self.assertEqual(rows_xt[0]['counter_price'], 2.56)
        self.assertEqual(rows_xt[0]['counter_volume_wan'], 2000.0)
        m_xt2 = {
            'message_id': 'xt-2',
            'conversation_id': 'conv-xt',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': '给我吧',
        }
        r_xt2 = emb.parse(m_xt2, r_xt.engine_out['state'], [m_xt])
        rows_xt2 = build_bond_business_rows(r_xt2.engine_out, message=m_xt2, parser_trace=r_xt2.parser_trace)
        self.assertEqual(rows_xt2[0]['intent_category'], '询价')
        self.assertEqual(rows_xt2[0]['our_direction'], 'bid')
        self.assertEqual(rows_xt2[0]['our_price'], 2.56)
        self.assertEqual(rows_xt2[0]['our_volume_wan'], 2000.0)
        self.assertEqual(rows_xt2[0]['counter_price'], 2.56)
        self.assertEqual(rows_xt2[0]['counter_volume_wan'], 2000.0)

        # 完整重放 case2.0-0410::case1 (23农行永续债01 + 2.01成交价出2k -> 015先bid -> 24舟山交投 -> 2.015*/2.01行情 -> 015给你2k -> 我看看 -> 要2000吧 -> 2.015行权成交)
        st_nh: dict = {}
        hist_nh: list[dict] = []
        nh_turns = [
            ('nh-1', 'received', '2.73Y+N    242380017.IB    23农行永续债01    2.01(*,行权)/1.96*    --/5000    AAA   票面: 3.21    中债估值: 2.0083|2.4473    中证估值: 1.9975    发行量: 400亿    到期日: 2028-08-28   北京    上田    \n2.01成交价出2k'),
            ('nh-2', 'sent', '015先bid'),
            ('nh-3', 'received', '3.81Y    032481013.IB    24舟山交投PPN003    --/2.26*    --/2000    AA+   票面: 2.39    中债估值: 2.3245    中证估值: 2.3194    发行量: 8亿    到期日: 2029-09-26   浙江省    上田   私募债 \n市场成交 2.30'),
            ('nh-4', 'received', '2.73Y+N    242380017.IB    23农行永续债01    2.015*/2.01(*,明天+0)    --/2000    AAA   票面: 3.21    中债估值: 2.0083|2.4473    中证估值: 1.9975    发行量: 400亿    到期日: 2028-08-28   北京    上田'),
            ('nh-5', 'received', '015给你2k。'),
            ('nh-6', 'sent', '我看看'),
            ('nh-7', 'sent', '要2000吧'),
            ('nh-8', 'received', '【上田】2.73Y+N  242380017.IB  23农行永续债01  2.015行权  2000  12.04+0  泰康资管 出给 中国'),
        ]
        nh_rows_by_id: dict[str, list[dict]] = {}
        for tid_nh, dir_nh, txt_nh in nh_turns:
            m_cur = {'message_id': tid_nh, 'conversation_id': 'conv-nh', 'message_direction': dir_nh, 'message_time': None, 'raw_text': txt_nh}
            r_cur = emb.parse(m_cur, st_nh, hist_nh)
            st_nh = r_cur.engine_out['state']
            hist_nh.append(m_cur)
            nh_rows_by_id[tid_nh] = build_bond_business_rows(r_cur.engine_out, message=m_cur, parser_trace=r_cur.parser_trace)

        # Turn 1: 结构化行情 + "2.01成交价出2k" => 以后面非标准短语为准：方向=bid，对手报 2.01 / 2000（覆盖 1.96 / 5000）
        self.assertEqual(nh_rows_by_id['nh-1'][0]['intent_category'], '行情')
        self.assertEqual(nh_rows_by_id['nh-1'][0]['our_direction'], 'bid')
        self.assertEqual(nh_rows_by_id['nh-1'][0]['counter_price'], 2.01)
        self.assertEqual(nh_rows_by_id['nh-1'][0]['counter_volume_wan'], 2000.0)
        # Turn 2: 我方 "015先bid" => 2.015（绝不四舍五入成 2.02）
        self.assertEqual(nh_rows_by_id['nh-2'][0]['intent_category'], '询价')
        self.assertEqual(nh_rows_by_id['nh-2'][0]['our_direction'], 'bid')
        self.assertEqual(nh_rows_by_id['nh-2'][0]['our_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-2'][0]['counter_price'], 2.01)
        # Turn 3: 24舟山交投PPN003 + "市场成交 2.30" => 行情（绝不是成交），对手报更新为 2.3
        self.assertEqual(nh_rows_by_id['nh-3'][0]['intent_category'], '行情')
        self.assertEqual(nh_rows_by_id['nh-3'][0]['counter_price'], 2.3)
        # Turn 4: 询价进行中对手方发同券格式化报价 "2.015*/2.01(*,明天+0) --/2000" => 归为询价（对方修改询价），更新对手方报价/报量，我方报价保持 2.015
        self.assertEqual(nh_rows_by_id['nh-4'][0]['intent_category'], '询价')
        self.assertEqual(nh_rows_by_id['nh-4'][0]['sub_intent'], '对方修改询价')
        self.assertEqual(nh_rows_by_id['nh-4'][0]['our_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-4'][0]['counter_price'], 2.01)
        self.assertEqual(nh_rows_by_id['nh-4'][0]['counter_volume_wan'], 2000.0)
        # Turn 5: 对手方 "015给你2k。" => 基于同券最新行情 2.01 还原为 2.015
        self.assertEqual(nh_rows_by_id['nh-5'][0]['intent_category'], '询价')
        self.assertEqual(nh_rows_by_id['nh-5'][0]['counter_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-5'][0]['counter_volume_wan'], 2000.0)
        # Turn 6: "我看看" 纯过场语不出无意义修改行
        self.assertEqual(nh_rows_by_id['nh-6'], [])
        # Turn 7: 我方 "要2000吧" => 我方 2.015 / 2000，原文无行权无日期，行权与清算日均为空
        self.assertEqual(nh_rows_by_id['nh-7'][0]['our_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-7'][0]['our_volume_wan'], 2000.0)
        self.assertEqual(nh_rows_by_id['nh-7'][0]['counter_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-7'][0]['exercise_type'], '')
        self.assertEqual(nh_rows_by_id['nh-7'][0]['settlement_date'], '')
        # Turn 8: 正式成交单 "2.015行权 2000 12.04+0" => 成交价 '2.015'，行权='行权'，清算日='12月4日'
        self.assertEqual(nh_rows_by_id['nh-8'][0]['intent_category'], '成交')
        self.assertEqual(nh_rows_by_id['nh-8'][0]['deal_price_display'], '2.015')
        self.assertEqual(nh_rows_by_id['nh-8'][0]['our_price'], 2.015)
        self.assertEqual(nh_rows_by_id['nh-8'][0]['exercise_type'], '行权')
        self.assertEqual(nh_rows_by_id['nh-8'][0]['settlement_date'], '12月4日')
        # Turn 9: 正式成交单之后再发单句 "done"（double_confirmed 二次确认）=> 原文无行权与日期，绝不继承出虚假行权或清算日
        m_nh9 = {'message_id': 'nh-9', 'conversation_id': 'conv-nh', 'message_direction': 'received', 'message_time': None, 'raw_text': 'done'}
        r_nh9 = emb.parse(m_nh9, st_nh, hist_nh)
        rows_nh9 = build_bond_business_rows(r_nh9.engine_out, message=m_nh9, parser_trace=r_nh9.parser_trace)
        self.assertEqual(rows_nh9[0]['intent_category'], '成交')
        self.assertEqual(rows_nh9[0]['exercise_type'], '')
        self.assertEqual(rows_nh9[0]['settlement_date'], '')

        # === G. 我方结构化行情 + 非标准短语：只更新我方量价方向，不更新对手方；疑问短语不更新 ===
        m_our_qp = {
            'message_id': 'oqp-1',
            'conversation_id': 'conv-oqp',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': '2.49Y+NY 524289.SZ 25川担Y1 (特) 2.28(* 行权)/2.26(* 行权) 1000(* 行权)/-- AAA/-- 国利 中债估值(行/到):2.2608/2.6223\n26点1000',
        }
        r_our_qp = emb.parse(m_our_qp, {}, [])
        rows_our_qp = build_bond_business_rows(r_our_qp.engine_out, message=m_our_qp, parser_trace=r_our_qp.parser_trace)
        self.assertEqual(rows_our_qp[0]['intent_category'], '询价')
        self.assertEqual(rows_our_qp[0]['our_direction'], 'bid')
        self.assertEqual(rows_our_qp[0]['our_price'], 2.26)
        self.assertEqual(rows_our_qp[0]['our_volume_wan'], 1000.0)
        self.assertIsNone(rows_our_qp[0]['counter_price'])
        self.assertIsNone(rows_our_qp[0]['counter_volume_wan'])

        # === H. tkn / gvn 双向语义（我方tkn=bid，对方tkn=ofr；我方gvn=ofr，对方gvn=bid）且不带虚假行权/清算日 ===
        # 1) 对方出 2.15 3000 (带 明天+0 与 行权)，我方回 "tkn" => 我方 bid 2.15/3000，但 "tkn" 行本身行权=''、清算日=''
        st_tg1: dict = {}
        m_tg1_a = {'message_id': 'tg1-a', 'conversation_id': 'c-tg1', 'message_direction': 'received', 'message_time': None, 'raw_text': '240210.IB 24国开10 2.15行权 3000 明天+0 给你'}
        r_tg1_a = emb.parse(m_tg1_a, st_tg1, [])
        st_tg1 = r_tg1_a.engine_out['state']
        m_tg1_b = {'message_id': 'tg1-b', 'conversation_id': 'c-tg1', 'message_direction': 'sent', 'message_time': None, 'raw_text': 'tkn'}
        r_tg1_b = emb.parse(m_tg1_b, st_tg1, [m_tg1_a])
        rows_tg1_b = build_bond_business_rows(r_tg1_b.engine_out, message=m_tg1_b, parser_trace=r_tg1_b.parser_trace)
        self.assertEqual(rows_tg1_b[0]['our_direction'], 'bid')
        self.assertEqual(rows_tg1_b[0]['our_price'], 2.15)
        self.assertEqual(rows_tg1_b[0]['our_volume_wan'], 3000.0)
        self.assertEqual(rows_tg1_b[0]['exercise_type'], '')
        self.assertEqual(rows_tg1_b[0]['settlement_date'], '')

        # 2) 我方出 2.18 2000，对方回 "tkn" => 对方要=我方卖(ofr)，行权=''、清算日=''
        st_tg2: dict = {}
        m_tg2_a = {'message_id': 'tg2-a', 'conversation_id': 'c-tg2', 'message_direction': 'sent', 'message_time': None, 'raw_text': '240210.IB 24国开10 2.18行权 ofr 2000 T+1'}
        r_tg2_a = emb.parse(m_tg2_a, st_tg2, [])
        st_tg2 = r_tg2_a.engine_out['state']
        m_tg2_b = {'message_id': 'tg2-b', 'conversation_id': 'c-tg2', 'message_direction': 'received', 'message_time': None, 'raw_text': 'tkn'}
        r_tg2_b = emb.parse(m_tg2_b, st_tg2, [m_tg2_a])
        rows_tg2_b = build_bond_business_rows(r_tg2_b.engine_out, message=m_tg2_b, parser_trace=r_tg2_b.parser_trace)
        self.assertEqual(rows_tg2_b[0]['our_direction'], 'ofr')
        self.assertEqual(rows_tg2_b[0]['counter_price'], 2.18)
        self.assertEqual(rows_tg2_b[0]['counter_volume_wan'], 2000.0)
        self.assertEqual(rows_tg2_b[0]['exercise_type'], '')
        self.assertEqual(rows_tg2_b[0]['settlement_date'], '')

        # 3) 对方收 2.12 4000，我方回 "gvn" => 我方给=我方卖(ofr)，行权=''、清算日=''
        st_tg3: dict = {}
        m_tg3_a = {'message_id': 'tg3-a', 'conversation_id': 'c-tg3', 'message_direction': 'received', 'message_time': None, 'raw_text': '240210.IB 24国开10 2.12 bid 4000 给我'}
        r_tg3_a = emb.parse(m_tg3_a, st_tg3, [])
        st_tg3 = r_tg3_a.engine_out['state']
        m_tg3_b = {'message_id': 'tg3-b', 'conversation_id': 'c-tg3', 'message_direction': 'sent', 'message_time': None, 'raw_text': 'gvn'}
        r_tg3_b = emb.parse(m_tg3_b, st_tg3, [m_tg3_a])
        rows_tg3_b = build_bond_business_rows(r_tg3_b.engine_out, message=m_tg3_b, parser_trace=r_tg3_b.parser_trace)
        self.assertEqual(rows_tg3_b[0]['our_direction'], 'ofr')
        self.assertEqual(rows_tg3_b[0]['our_price'], 2.12)
        self.assertEqual(rows_tg3_b[0]['our_volume_wan'], 4000.0)
        self.assertEqual(rows_tg3_b[0]['exercise_type'], '')
        self.assertEqual(rows_tg3_b[0]['settlement_date'], '')

        # 4) 我方收 2.10 5000，对方回 "gvn" => 对方给=我方买(bid)，行权=''、清算日=''
        st_tg4: dict = {}
        m_tg4_a = {'message_id': 'tg4-a', 'conversation_id': 'c-tg4', 'message_direction': 'sent', 'message_time': None, 'raw_text': '240210.IB 24国开10 2.10行权 bid 5000 +0'}
        r_tg4_a = emb.parse(m_tg4_a, st_tg4, [])
        st_tg4 = r_tg4_a.engine_out['state']
        m_tg4_b = {'message_id': 'tg4-b', 'conversation_id': 'c-tg4', 'message_direction': 'received', 'message_time': None, 'raw_text': 'gvn'}
        r_tg4_b = emb.parse(m_tg4_b, st_tg4, [m_tg4_a])
        rows_tg4_b = build_bond_business_rows(r_tg4_b.engine_out, message=m_tg4_b, parser_trace=r_tg4_b.parser_trace)
        self.assertEqual(rows_tg4_b[0]['our_direction'], 'bid')
        self.assertEqual(rows_tg4_b[0]['counter_price'], 2.10)
        self.assertEqual(rows_tg4_b[0]['counter_volume_wan'], 5000.0)
        self.assertEqual(rows_tg4_b[0]['exercise_type'], '')
        self.assertEqual(rows_tg4_b[0]['settlement_date'], '')

        # === I. 价格小数精度规则：仅『估值 ± x』保留2位小数四舍五入，其余所有价格（收益率/净价/全价/尾数还原）原样保留小数位 ===
        st_prec: dict = {}
        m_pr1 = {
            'message_id': 'pr-1',
            'conversation_id': 'c-prec',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': '4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26/2.2575 --/2000 中债估值:2.2306 【平安】',
        }
        r_pr1 = emb.parse(m_pr1, st_prec, [])
        st_prec = r_pr1.engine_out['state']
        rows_pr1 = build_bond_business_rows(r_pr1.engine_out, message=m_pr1, parser_trace=r_pr1.parser_trace)
        self.assertEqual(rows_pr1[0]['intent_category'], '行情')
        self.assertIsNone(rows_pr1[0]['counter_price'])
        self.assertEqual(r_pr1.engine_out['quote_results'][0]['fields']['ofr_yield_pct'], 2.2575)

        m_pr2 = {'message_id': 'pr-2', 'conversation_id': 'c-prec', 'message_direction': 'sent', 'message_time': None, 'raw_text': '估值+1.5bp bid 2000'}
        r_pr2 = emb.parse(m_pr2, st_prec, [m_pr1])
        st_prec = r_pr2.engine_out['state']
        rows_pr2 = build_bond_business_rows(r_pr2.engine_out, message=m_pr2, parser_trace=r_pr2.parser_trace)
        # 估值±x: 2.2306 + 1.5bp = 2.2456 -> 保留2位小数四舍五入为 2.25；显式 4 位小数对手价 2.2575 原样保留，绝不四舍五入为 2.26
        self.assertEqual(rows_pr2[0]['our_price'], 2.25)
        self.assertEqual(rows_pr2[0]['counter_price'], 2.2575)

        m_pr3 = {'message_id': 'pr-3', 'conversation_id': 'c-prec', 'message_direction': 'sent', 'message_time': None, 'raw_text': '净价99.12345 bid 2000'}
        r_pr3 = emb.parse(m_pr3, st_prec, [m_pr1, m_pr2])
        rows_pr3 = build_bond_business_rows(r_pr3.engine_out, message=m_pr3, parser_trace=r_pr3.parser_trace)
        # 5位小数净价 99.12345 原样保留，不做2位或4位四舍五入
        self.assertEqual(rows_pr3[0]['our_price'], 99.12345)

    def test_07_batch_inquiry_deal_context_quote_and_withdraw_ignore(self) -> None:
        """专项测试 1111.xlsx 对齐规则：
        1. case39 同券多档 + 多券无方向报价 -> 跟帖 'ofr' (5条询价) -> '要' (5条询价) -> '好' (5条询价) -> '[withdraw msg]' (0条) -> 5笔正式成交单 (5条成交)；
        2. case24 3只券行情 -> '都可以点' -> '好' -> 口头 'done' 批量出 3 笔成交；
        3. case15 我方 2 笔询价 -> 对手方回复 'all' 批量确认 2 笔询价；
        4. 我方转发对手盘口并追问议价（'3k 可以点 问问价格能不能好点儿'）我方价留空、保留对手价量，后续 '好' 落定我方价；
        5. 多券行情转询价按单券独立判定『行权』，以及粘连量 'bid3k'、同音 '窝点2k'、对手 '给你' 承接我方价量。
        """
        emb = EmbeddedBondParserDriver(BondPipeline(ParserConfig.from_env({'LLM_POLICY_ALL': 'off'})))

        # === 1. case39: 5笔（含同券不同量分笔 1000+2000 与 1000+3000）批量询价与批量成交 + [withdraw msg] 忽略 ===
        st39: dict = {}
        hist39: list[dict] = []
        c39_turns = [
            (
                'c39-1',
                'received',
                (
                    '4.52Y+N  242580025.IB  25兴业银行永续债02BC  2.38行权  1000  12.08+0\n'
                    '4.52Y+N  242580025.IB  25兴业银行永续债02BC  2.38行权  2000  12.08+0\n'
                    '1.21Y+N  092280016.IB  22农业银行永续债01  1.79行权  5000  12.08+0\n'
                    '4.79Y+N  242580041.IB  25光大银行永续债01  2.41行权  1000  12.08+0\n'
                    '4.79Y+N  242580041.IB  25光大银行永续债01  2.41行权  3000  12.08+0'
                ),
            ),
            ('c39-2', 'received', 'ofr'),
            ('c39-3', 'sent', '要'),
            ('c39-4', 'received', '好'),
            ('c39-5', 'received', '[withdraw msg]'),
            (
                'c39-6',
                'received',
                (
                    '【国利】1) 4.52Y+N 242580025.IB 25兴业银行永续债02BC 2.38行权 1000 12.08+0 招银理财 出给 中国\n'
                    '【国利】2) 4.52Y+N 242580025.IB 25兴业银行永续债02BC 2.38行权 2000 12.08+0 兴银理财 出给 中国\n'
                    '【国利】3) 1.21Y+N 092280016.IB 22农业银行永续债01 1.79行权 5000 12.08+0 工银理财 出给 中国\n'
                    '【国利】4) 4.79Y+N 242580041.IB 25光大银行永续债01 2.41行权 1000 12.08+0 中邮理财 出给 中国\n'
                    '【国利】5) 4.79Y+N 242580041.IB 25光大银行永续债01 2.41行权 3000 12.08+0 鹏华基金 出给 中国'
                ),
            ),
        ]
        c39_rows: dict[str, list[dict]] = {}
        for mid_i, dir_i, txt_i in c39_turns:
            m_i = {'message_id': mid_i, 'conversation_id': 'conv-c39', 'message_direction': dir_i, 'message_time': None, 'raw_text': txt_i}
            r_i = emb.parse(m_i, st39, hist39)
            st39 = r_i.engine_out['state']
            hist39.append(m_i)
            c39_rows[mid_i] = build_bond_business_rows(r_i.engine_out, message=m_i, parser_trace=r_i.parser_trace)

        self.assertEqual(len(c39_rows['c39-1']), 5)
        self.assertTrue(all(r['intent_category'] == '行情' and r['our_direction'] == '' and r['counter_price'] is None for r in c39_rows['c39-1']))

        self.assertEqual(len(c39_rows['c39-2']), 5)
        self.assertTrue(all(r['intent_category'] == '询价' and r['sub_intent'] == '对方新增询价' and r['our_direction'] == 'bid' for r in c39_rows['c39-2']))
        self.assertEqual([r['counter_volume_wan'] for r in c39_rows['c39-2']], [1000.0, 2000.0, 5000.0, 1000.0, 3000.0])

        self.assertEqual(len(c39_rows['c39-3']), 5)
        self.assertTrue(all(r['intent_category'] == '询价' and r['our_direction'] == 'bid' for r in c39_rows['c39-3']))
        self.assertEqual([r['our_volume_wan'] for r in c39_rows['c39-3']], [1000.0, 2000.0, 5000.0, 1000.0, 3000.0])
        self.assertEqual([r['our_price'] for r in c39_rows['c39-3']], [2.38, 2.38, 1.79, 2.41, 2.41])

        self.assertEqual(len(c39_rows['c39-4']), 5)
        self.assertTrue(all(r['intent_category'] == '询价' and r['sub_intent'] == '对方修改询价' for r in c39_rows['c39-4']))

        self.assertEqual(c39_rows['c39-5'], [])

        self.assertEqual(len(c39_rows['c39-6']), 5)
        self.assertTrue(all(r['intent_category'] == '成交' and r['sub_intent'] == '新增成交' for r in c39_rows['c39-6']))
        self.assertEqual([r['deal_volume_wan'] for r in c39_rows['c39-6']], [1000.0, 2000.0, 5000.0, 1000.0, 3000.0])
        self.assertEqual(len({r['deal_id'] for r in c39_rows['c39-6']}), 5)

        # === 2. case24: 3只券行情 -> '都可以点' -> '好' -> 口头 'done' 批量成交 3 笔 ===
        st24: dict = {}
        hist24: list[dict] = []
        c24_turns = [
            (
                'c24-1',
                'received',
                (
                    '1.5Y 102480001.IB 24测试城投MTN001 --/1.95* --/2000 AAA 中债:1.9600\n'
                    '2.0Y 102480002.IB 24测试城投MTN002 --/2.05* --/3000 AAA 中债:2.0600\n'
                    '2.5Y 102480003.IB 24测试城投MTN003 --/2.15* --/4000 AAA 中债:2.1600'
                ),
            ),
            ('c24-2', 'sent', '都可以点'),
            ('c24-3', 'received', '好'),
            ('c24-4', 'received', 'done'),
        ]
        c24_rows: dict[str, list[dict]] = {}
        for mid_i, dir_i, txt_i in c24_turns:
            m_i = {'message_id': mid_i, 'conversation_id': 'conv-c24', 'message_direction': dir_i, 'message_time': None, 'raw_text': txt_i}
            r_i = emb.parse(m_i, st24, hist24)
            st24 = r_i.engine_out['state']
            hist24.append(m_i)
            c24_rows[mid_i] = build_bond_business_rows(r_i.engine_out, message=m_i, parser_trace=r_i.parser_trace)
        self.assertEqual(len(c24_rows['c24-2']), 3)
        self.assertEqual([r['our_price'] for r in c24_rows['c24-2']], [1.95, 2.05, 2.15])
        self.assertEqual(len(c24_rows['c24-3']), 3)
        self.assertEqual(len(c24_rows['c24-4']), 3)
        self.assertTrue(all(r['intent_category'] == '成交' for r in c24_rows['c24-4']))

        # === 3. case15: 我方 2 笔询价 -> 对手方回复 'all' 批量确认 ===
        st15: dict = {}
        m15_1 = {'message_id': 'c15-1', 'conversation_id': 'conv-c15', 'message_direction': 'sent', 'message_time': None, 'raw_text': '102480001.IB 24测试MTN001 1.95 bid 2000\n102480002.IB 24测试MTN002 2.05 bid 3000'}
        r15_1 = emb.parse(m15_1, st15, [])
        st15 = r15_1.engine_out['state']
        m15_2 = {'message_id': 'c15-2', 'conversation_id': 'conv-c15', 'message_direction': 'received', 'message_time': None, 'raw_text': 'all'}
        r15_2 = emb.parse(m15_2, st15, [m15_1])
        rows15_2 = build_bond_business_rows(r15_2.engine_out, message=m15_2, parser_trace=r15_2.parser_trace)
        self.assertEqual(len(rows15_2), 2)
        self.assertEqual([r['counter_price'] for r in rows15_2], [1.95, 2.05])
        self.assertEqual([r['counter_volume_wan'] for r in rows15_2], [2000.0, 3000.0])

        # === 4. 我方转发对手盘口并追问议价 ('3k 可以点 问问价格能不能好点儿') ===
        st_zc: dict = {}
        m_zc1 = {
            'message_id': 'zc-1',
            'conversation_id': 'conv-zc',
            'message_direction': 'sent',
            'message_time': None,
            'raw_text': '1.5233Y+2Y  254939.SH  24镇城03  --/2.0000(* 行权)  /3000(* 行权)  AA+/--  国利  中债(行/到)  2.0210/2.3806  私募  10:28:34\n3k 可以点   问问价格能不能好点儿',
        }
        r_zc1 = emb.parse(m_zc1, st_zc, [])
        st_zc = r_zc1.engine_out['state']
        rows_zc1 = build_bond_business_rows(r_zc1.engine_out, message=m_zc1, parser_trace=r_zc1.parser_trace)
        self.assertEqual(rows_zc1[0]['our_direction'], 'bid')
        self.assertIsNone(rows_zc1[0]['our_price'])
        self.assertEqual(rows_zc1[0]['our_volume_wan'], 3000.0)
        self.assertEqual(r_zc1.engine_out['quote_results'], [])
        self.assertEqual(r_zc1.engine_out['message_analysis']['target_quote_ids'], [])
        self.assertFalse(r_zc1.engine_out['state']['quotes'])
        self.assertIsNone(rows_zc1[0]['counter_price'])
        self.assertIsNone(rows_zc1[0]['counter_volume_wan'])
        self.assertIsNone(r_zc1.engine_out['current_results'][0]['fields'].get('counter_yield_pct'))
        self.assertIsNone(r_zc1.engine_out['current_results'][0]['fields'].get('counter_volume_wan'))
        m_zc2 = {'message_id': 'zc-2', 'conversation_id': 'conv-zc', 'message_direction': 'received', 'message_time': None, 'raw_text': '好'}
        r_zc2 = emb.parse(m_zc2, st_zc, [m_zc1])
        rows_zc2 = build_bond_business_rows(r_zc2.engine_out, message=m_zc2, parser_trace=r_zc2.parser_trace)
        self.assertEqual(rows_zc2[0]['our_price'], 2.0)
        self.assertEqual(rows_zc2[0]['counter_price'], 2.0)

        # === 5. 多券行情转询价按单券独立判定『行权』 + 粘连量 'bid3k' + 同音 '窝点2k' + 对手 '给你' ===
        st_exm: dict = {}
        m_exm1 = {'message_id': 'exm-1', 'conversation_id': 'conv-exm', 'message_direction': 'sent', 'message_time': None, 'raw_text': 'ofr \n25富春湾PPN001\n25民生银行二级资本债01'}
        r_exm1 = emb.parse(m_exm1, st_exm, [])
        st_exm = r_exm1.engine_out['state']
        m_exm2 = {
            'message_id': 'exm-2',
            'conversation_id': 'conv-exm',
            'message_direction': 'received',
            'message_time': None,
            'raw_text': (
                '2.95Y+NY(休1)    25富春湾PPN001    032580727.IB    私募债    2.28(*,行权)  -- / 2.20(*,行权)  --    AA+    中债估值:2.312/2.7827\n'
                '4.39Y+5Y    25民生银行二级资本债01    232580006.IB    2.41*  -- / 2.37*  5000    AAA    中债估值:2.3587/2.723'
            ),
        }
        r_exm2 = emb.parse(m_exm2, st_exm, [m_exm1])
        rows_exm2 = build_bond_business_rows(r_exm2.engine_out, message=m_exm2, parser_trace=r_exm2.parser_trace)
        by_name_exm = {r['bond_name']: r for r in rows_exm2}
        self.assertEqual(by_name_exm['25富春湾PPN001']['intent_category'], '询价')
        self.assertEqual(by_name_exm['25富春湾PPN001']['exercise_type'], '行权')
        self.assertEqual(by_name_exm['25民生银行二级资本债01']['intent_category'], '询价')
        self.assertEqual(by_name_exm['25民生银行二级资本债01']['exercise_type'], '')

        m_glued = {'message_id': 'gl-1', 'conversation_id': 'conv-gl', 'message_direction': 'sent', 'message_time': None, 'raw_text': '102580001.IB 25成都工投MTN001  2.33 bid3k'}
        r_glued = emb.parse(m_glued, {}, [])
        rows_glued = build_bond_business_rows(r_glued.engine_out, message=m_glued, parser_trace=r_glued.parser_trace)
        self.assertEqual(rows_glued[0]['our_price'], 2.33)
        self.assertEqual(rows_glued[0]['our_volume_wan'], 3000.0)

        st_wd: dict = {}
        m_wd1 = {'message_id': 'wd-1', 'conversation_id': 'conv-wd', 'message_direction': 'received', 'message_time': None, 'raw_text': '102484830.IB 24悦达MTN005 2.19 2000 给你'}
        r_wd1 = emb.parse(m_wd1, st_wd, [])
        st_wd = r_wd1.engine_out['state']
        m_wd2 = {'message_id': 'wd-2', 'conversation_id': 'conv-wd', 'message_direction': 'received', 'message_time': None, 'raw_text': '窝点2k'}
        r_wd2 = emb.parse(m_wd2, st_wd, [m_wd1])
        rows_wd2 = build_bond_business_rows(r_wd2.engine_out, message=m_wd2, parser_trace=r_wd2.parser_trace)
        self.assertEqual(rows_wd2[0]['our_volume_wan'], 2000.0)

        st_gn: dict = {}
        m_gn1 = {'message_id': 'gn-1', 'conversation_id': 'conv-gn', 'message_direction': 'sent', 'message_time': None, 'raw_text': '102580002.IB 25测试城投MTN009 2.46 bid 11000'}
        r_gn1 = emb.parse(m_gn1, st_gn, [])
        st_gn = r_gn1.engine_out['state']
        m_gn2 = {'message_id': 'gn-2', 'conversation_id': 'conv-gn', 'message_direction': 'received', 'message_time': None, 'raw_text': '给你'}
        r_gn2 = emb.parse(m_gn2, st_gn, [m_gn1])
        rows_gn2 = build_bond_business_rows(r_gn2.engine_out, message=m_gn2, parser_trace=r_gn2.parser_trace)
        self.assertEqual(rows_gn2[0]['counter_price'], 2.46)
        self.assertEqual(rows_gn2[0]['counter_volume_wan'], 11000.0)

        # === 6. 跨券插话后的无引用拍板归属 (R159-R169)：跳过对手尚未报价的新挂单 B，命中对手已出盘口待确认的 A，A 成交后自动退栈回 B ===
        st_cb: dict = {}
        hist_cb: list[dict] = []
        cb_turns = [
            ('cb-1', 'sent', '242580044.IB 25青岛农商行永续债01  2.455 以上收~~~~'),
            ('cb-2', 'received', '2.46 有'),
            ('cb-3', 'received', '2k'),
            ('cb-4', 'sent', '257357.SH 25华源C2  2.45 bid\n~~~~'),
            ('cb-5', 'sent', '这个要'),
            ('cb-6', 'received', '【国利】 1) 买入    4.9Y+NY    242580044.IB    25青岛农商行永续债01    2.46行权  2000   11.05+0 上饶银行 出给 中国理财'),
            ('cb-7', 'sent', '这个有出吗'),
            ('cb-8', 'received', '给你1k吧'),
            ('cb-9', 'sent', '好'),
        ]
        cb_rows: dict[str, list[dict]] = {}
        for mid_c, dir_c, txt_c in cb_turns:
            m_c = {'message_id': mid_c, 'conversation_id': 'conv-cb', 'message_direction': dir_c, 'message_time': None, 'raw_text': txt_c}
            r_c = emb.parse(m_c, st_cb, hist_cb)
            st_cb = r_c.engine_out['state']
            hist_cb.append(m_c)
            cb_rows[mid_c] = build_bond_business_rows(r_c.engine_out, message=m_c, parser_trace=r_c.parser_trace)
        # cb-5 "这个要" 跳过刚单方面挂出的 25华源C2，命中对手已报 2.46/2000 的 25青岛农商行永续债01
        self.assertEqual(cb_rows['cb-5'][0]['bond_name'], '25青岛农商行永续债01')
        self.assertEqual(cb_rows['cb-5'][0]['our_price'], 2.46)
        self.assertEqual(cb_rows['cb-5'][0]['our_volume_wan'], 2000.0)
        # cb-6 青岛农商成交 2.46/2000 后，cb-7/8/9 自动退栈回到 25华源C2 并严格遵循 K4（cb-8 对手给 1k 不提前写我方量，cb-9 我方说"好"再承接 1000）
        self.assertEqual(cb_rows['cb-6'][0]['intent_category'], '成交')
        self.assertEqual(cb_rows['cb-7'][0]['bond_name'], '25华源C2')
        self.assertEqual(cb_rows['cb-8'][0]['bond_name'], '25华源C2')
        self.assertIsNone(cb_rows['cb-8'][0]['our_volume_wan'])
        self.assertEqual(cb_rows['cb-8'][0]['counter_volume_wan'], 1000.0)
        self.assertEqual(cb_rows['cb-9'][0]['bond_name'], '25华源C2')
        self.assertEqual(cb_rows['cb-9'][0]['our_volume_wan'], 1000.0)


if __name__ == '__main__':
    unittest.main()
