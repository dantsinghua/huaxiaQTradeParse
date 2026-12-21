"""主分支 11 项代码审计缺陷与 3 处同源连带点专项回归测试集。

覆盖清单：
1. 聊天空撤回 `[withdraw msg]` 不误撤资金成交、更不同轮重签新 `rd-...`；带成交要素撤回仅撤一次且不重开；
2. 「撤销成交」找不到活跃原单（如目标已撤或焦点已切至新询价）时，绝不回退误杀另一笔无关活跃成交；
3. 多笔四要素/已确认询价并存无唯一指向时，「好的成交」拒绝盲开多单；已撤成交询价后续轮次绝不死灰复燃；
4. 仅修改/补充押券要求、押券清单或清算速度时，已有资金成交单正常递增版本输出「修改成交」，且同轮保留询价业务行；
5. 资金验券过滤审批/渠道/条件话术（如「等经理通过后再押 1105001」），绝不伪造 `eligibility=通过` 或误发 `collateral.verify`；
6. 现券单句提及多只候选券且无法唯一消歧时，返回 `UNRESOLVED`，绝不按列表顺序串改第一只券；
7. 现券引用一条无券名的成交确认消息（如「成交」）做补户或续询时，通过 `deal_id` / `state['deals']` 精准还原被引用债券；
8. `huaxia.repo.message` 与业务 MQ 严格执行「先落 `hx_mq_outbox` 后投递 Kafka」：落库前抛错不污染内存去重（同进程重投可恢复），投递成功落库后跨进程重启不重发；
9. 模糊匹配同分平局（`match_status='ambiguous'`）顶层编号置空，现券补码与资金槽位/Kafka 报文绝不静默采信排序第一的编号。
"""
from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from huaxia.bond_parser.business_view import build_bond_business_rows, complete_bond_identity
from huaxia.es_sync_fuzzy import EsFuzzyService
from huaxia.mq_publisher import MqQueuePublisher
from huaxia.msg_receiver_service import SessionEngineHub
from huaxia.persistence import UnifiedRelationalStore
from huaxia.repo_parser.pipeline import RepoPipeline
from huaxia.spot_bond_context import process_spot_message

ROOT = Path(__file__).resolve().parents[1]


def _repo_msg(
    mid: str,
    raw_text: str,
    direction: str = 'sent',
    *,
    conv_id: str = 'repo-audit-conv',
    time_idx: int = 1,
    reply_to: str | None = None,
) -> dict:
    m = {
        'message_id': mid,
        'conversation_id': conv_id,
        'source_account_id': '华夏资金交易员',
        'sender_id': '华夏资金交易员' if direction == 'sent' else '对手方交易员',
        'our_trader_name': '华夏资金交易员',
        'counterparty_name': '招商银行',
        'message_direction': direction,
        'message_time': f'2026-12-10T10:{time_idx:02d}:00+08:00',
        'content_type': 'text',
        'raw_text': raw_text,
    }
    if reply_to:
        m['reply_to_message_id'] = reply_to
    return m


def _spot_msg(
    mid: str,
    raw_text: str,
    direction: str = 'sent',
    *,
    conv_id: str = 'spot-audit-conv',
    time_idx: int = 1,
    reply_to: str | None = None,
    reply_context: dict | None = None,
) -> dict:
    m = {
        'message_id': mid,
        'conversation_id': conv_id,
        'source_account_id': '华夏现券交易员',
        'sender_id': '华夏现券交易员' if direction == 'sent' else '国利经纪',
        'our_trader_name': '华夏现券交易员',
        'counterparty_name': '国利经纪',
        'message_direction': direction,
        'message_time': f'2026-12-10T10:{time_idx:02d}:00+08:00',
        'content_type': 'text',
        'raw_text': raw_text,
    }
    if reply_to:
        m['reply_to_message_id'] = reply_to
    if reply_context is not None:
        m['reply_context'] = reply_context
    return m


class MainDefectAuditRegressionsTest(unittest.TestCase):
    def test_01_chat_withdraw_msg_is_noop_never_withdraws_or_recreates_repo_deal(self) -> None:
        pipe = RepoPipeline(llm_enabled=False)
        m1 = _repo_msg('w-1', '青禾稳健19号借7D，5000万，1.58%，发海岳信托锦程8号。', 'sent', time_idx=1)
        r1 = pipe.parse({'message': m1, 'state': {}, 'history': []})
        self.assertEqual(len(r1.result['deal_results']), 1)
        did1 = r1.result['deal_results'][0]['deal_id']

        # 裸聊天撤回 "[withdraw msg]" -> 纯 noop，不撤成交、不新签成交、不出业务行
        m2 = _repo_msg('w-2', '[withdraw msg]', 'received', time_idx=2)
        r2 = pipe.parse({'message': m2, 'state': r1.state, 'history': [m1]})
        self.assertEqual(r2.result['deal_results'], [])
        self.assertEqual(r2.business_rows, [])
        self.assertEqual(len(r2.state['deals']), 1)
        self.assertEqual(r2.state['deals'][0]['deal_id'], did1)
        self.assertEqual(r2.state['deals'][0]['status'], 'confirmed')

        # 系统撤回副本没有业务撤单效力，不论由哪方回传。
        m3 = _repo_msg('w-3', '[withdraw msg] 青禾稳健19号借7D 5000万 1.58%', 'sent', time_idx=3)
        r3 = pipe.parse({'message': m3, 'state': r2.state, 'history': [m1, m2]})
        self.assertEqual(r3.result['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(r3.result['deal_results'], [])
        self.assertFalse(r3.result.get('withdrawn_results'))
        self.assertEqual(r3.business_rows, [])
        self.assertEqual(r3.state['deals'], r2.state['deals'])
        self.assertEqual(len(r3.state['deals']), 1)

        # 重复副本也不能再次改变成交状态。
        m4 = _repo_msg('w-4', '收到', 'received', time_idx=4)
        r4 = pipe.parse({'message': m4, 'state': r3.state, 'history': [m1, m2, m3]})
        self.assertEqual(r4.result['deal_results'], [])
        self.assertEqual(len(r4.state['deals']), 1)
        self.assertEqual(r4.state['deals'], r3.state['deals'])
        self.assertEqual(r4.state['deals'][0]['status'], 'confirmed')

    def test_02_withdraw_deal_missing_target_never_kills_other_active_deal(self) -> None:
        pipe = RepoPipeline(llm_enabled=False)
        # A 笔成交（7D 5000万 1.58%）
        m1 = _repo_msg('wd-1', '青禾稳健19号借7D，5000万，1.58%，发海岳信托锦程8号。', 'sent', time_idx=1)
        r1 = pipe.parse({'message': m1, 'state': {}, 'history': []})
        deal_a_id = r1.result['deal_results'][0]['deal_id']

        # B 笔成交（14D 3000万 1.65%）
        m2 = _repo_msg('wd-2', '如意宝1号借14D，3000万，1.65%，发华泰鸿利3号。', 'sent', time_idx=2)
        r2 = pipe.parse({'message': m2, 'state': r1.state, 'history': [m1]})
        deal_b_id = r2.result['deal_results'][0]['deal_id']
        self.assertNotEqual(deal_a_id, deal_b_id)

        # 先明确撤掉 B 笔成交
        m3 = _repo_msg('wd-3', '14D 3000万这笔撤销成交', 'sent', time_idx=3)
        r3 = pipe.parse({'message': m3, 'state': r2.state, 'history': [m1, m2]})
        self.assertEqual(len(r3.result['deal_results']), 1)
        self.assertEqual(r3.result['deal_results'][0]['deal_id'], deal_b_id)
        self.assertEqual(r3.result['deal_results'][0]['status'], 'withdrawn')

        # 再次针对已撤的 B 说「14D这笔撤销成交」以及无限定重复说「撤销成交」 -> 绝不误撤 A！
        m4 = _repo_msg('wd-4', '14D这笔撤销成交', 'received', time_idx=4)
        r4 = pipe.parse({'message': m4, 'state': r3.state, 'history': [m1, m2, m3]})
        self.assertEqual(r4.result['deal_results'], [])

        m5 = _repo_msg('wd-5', '撤销成交', 'received', time_idx=5)
        r5 = pipe.parse({'message': m5, 'state': r4.state, 'history': [m1, m2, m3, m4]})
        self.assertEqual(r5.result['deal_results'], [])

        deals_by_id = {d['deal_id']: d for d in r5.state['deals']}
        self.assertEqual(deals_by_id[deal_a_id]['status'], 'confirmed')
        self.assertEqual(deals_by_id[deal_b_id]['status'], 'withdrawn')

    def test_03_multi_inquiry_oral_deal_uniqueness_guard_and_reply_disambiguation(self) -> None:
        pipe = RepoPipeline(llm_enabled=False)
        m1 = _repo_msg('mo-1', '青禾稳健19号借7D 5000万 1.55%', 'sent', time_idx=1)
        r1 = pipe.parse({'message': m1, 'state': {}, 'history': []})
        m2 = _repo_msg('mo-2', '如意宝1号借14D 3000万 1.62%', 'sent', time_idx=2)
        r2 = pipe.parse({'message': m2, 'state': r1.state, 'history': [m1]})
        self.assertEqual(len(r2.state['inquiries']), 2)

        # 1) 两笔活跃询价四要素均齐备，无指向单发「好的成交」 -> 候选不唯一，拒绝盲开成交
        m3 = _repo_msg('mo-3', '好的成交', 'received', time_idx=3)
        r3 = pipe.parse({'message': m3, 'state': r2.state, 'history': [m1, m2]})
        self.assertEqual(r3.result['deal_results'], [])

        # 2) 即便两笔询价状态均已是 confirmed 且名下暂无活跃成交，无指向单发「好的成交」同样受唯一候选门禁约束，绝不同时炸出两笔成交
        st_two_confirmed = dict(r3.state)
        for inq_item in st_two_confirmed['inquiries']:
            inq_item['status'] = 'confirmed'
        m3b = _repo_msg('mo-3b', '好的成交', 'received', time_idx=4)
        r3b = pipe.parse({'message': m3b, 'state': st_two_confirmed, 'history': [m1, m2, m3]})
        self.assertEqual(r3b.result['deal_results'], [])

        # 3) 通过 reply_to_message_id 明确引用第 2 笔询价说「好的成交」 -> 唯一命中第 2 笔签发成交
        m4 = _repo_msg('mo-4', '好的成交', 'received', time_idx=5, reply_to='mo-2')
        r4 = pipe.parse({'message': m4, 'state': r3.state, 'history': [m1, m2, m3]})
        self.assertEqual(len(r4.result['deal_results']), 1)
        self.assertEqual(r4.result['deal_results'][0]['fields']['amount_wan'], 3000.0)

    def test_04_collateral_and_speed_updates_modify_existing_repo_deal_and_keep_inquiry_row(self) -> None:
        pipe = RepoPipeline(llm_enabled=False)
        # Turn 1: 同轮新建六要素询价并达成成交 -> 同时保留「成交」与「询价」两条业务行
        m1 = _repo_msg('cs-1', '青禾稳健19号借7D，5000万，1.58%，发海岳信托锦程8号。', 'sent', time_idx=1)
        r1 = pipe.parse({'message': m1, 'state': {}, 'history': []})
        cats1 = [row['intent_category'] for row in r1.business_rows]
        self.assertIn('成交', cats1)
        self.assertIn('询价', cats1)
        did = r1.result['deal_results'][0]['deal_id']
        self.assertEqual(r1.result['deal_results'][0]['version'], 1)

        # Turn 2: 只补/改押券品种 -> 触发成交单更新 version=2 (修改成交)
        m2 = _repo_msg('cs-2', '押AAA存单', 'sent', time_idx=2)
        r2 = pipe.parse({'message': m2, 'state': r1.state, 'history': [m1]})
        self.assertEqual(len(r2.result['deal_results']), 1)
        self.assertEqual(r2.result['deal_results'][0]['deal_id'], did)
        self.assertEqual(r2.result['deal_results'][0]['version'], 2)
        self.assertIn('AAA存单', r2.result['deal_results'][0]['fields']['collateral_summary'])
        deal_row2 = next(x for x in r2.business_rows if x['intent_category'] == '成交')
        self.assertEqual(deal_row2['sub_intent'], '修改成交')

        # Turn 3: 补充具体押券代码 -> 触发成交单更新 version=3，押券摘要同步包含具体券名
        m3 = _repo_msg('cs-3', '押券 1105001', 'sent', time_idx=3)
        r3 = pipe.parse({'message': m3, 'state': r2.state, 'history': [m1, m2]})
        self.assertEqual(len(r3.result['deal_results']), 1)
        self.assertEqual(r3.result['deal_results'][0]['version'], 3)
        self.assertIn('11工行01', r3.result['deal_results'][0]['fields']['collateral_summary'])

        # Turn 4: 同轮改利率 + 改 T+1 -> 成交单 version=4 (1.55%, T+1, 保留既有押券摘要)，且同时输出成交行与询价行
        m4 = _repo_msg('cs-4', '上面这笔利率改成1.55%，T+1。', 'received', time_idx=4)
        r4 = pipe.parse({'message': m4, 'state': r3.state, 'history': [m1, m2, m3]})
        self.assertEqual(len(r4.result['deal_results']), 1)
        d4 = r4.result['deal_results'][0]
        self.assertEqual(d4['version'], 4)
        self.assertEqual(d4['fields']['rate_pct'], 1.55)
        self.assertEqual(d4['fields']['settlement_speed'], 'T+1')
        self.assertIn('11工行01', d4['fields']['collateral_summary'])
        cats4 = [row['intent_category'] for row in r4.business_rows]
        self.assertIn('成交', cats4)
        self.assertIn('询价', cats4)

    def test_05_collateral_verification_rejects_manager_approval_and_channel_phrases(self) -> None:
        pipe = RepoPipeline(llm_enabled=False)
        for idx, txt in enumerate(
            (
                '等经理通过后再押 1105001',
                '风控审批通过后质押 1105001',
                '通过微信发你押券 1105001',
            ),
            start=1,
        ):
            m = _repo_msg(f'appr-{idx}', txt, 'sent', conv_id=f'appr-c{idx}', time_idx=idx)
            resp = pipe.parse({'message': m, 'state': {}, 'history': []})
            cols = resp.result.get('collateral_results') or []
            self.assertEqual(len(cols), 1, txt)
            self.assertEqual(cols[0]['kind'], 'COLLATERAL_REQUEST', txt)
            self.assertNotIn('eligibility', cols[0]['bond_items'][0], txt)
            topics = [x['topic'] for x in resp.mq_messages]
            self.assertNotIn('huaxia.repo.collateral.verify', topics, txt)

        # 真实逐券验券结论仍正常识别为 COLLATERAL_RESULT 并输出 huaxia.repo.collateral.verify
        m_ok = _repo_msg('appr-ok', '押券核验：1105001 通过 95折', 'received', conv_id='appr-cok', time_idx=5)
        r_ok = pipe.parse({'message': m_ok, 'state': {}, 'history': []})
        self.assertEqual(r_ok.result['collateral_results'][0]['kind'], 'COLLATERAL_RESULT')
        self.assertEqual(r_ok.result['collateral_results'][0]['bond_items'][0]['eligibility'], '通过')
        verify_msgs = [x for x in r_ok.mq_messages if x['topic'] == 'huaxia.repo.collateral.verify']
        self.assertEqual(len(verify_msgs), 1)
        self.assertIs(verify_msgs[0]['payload']['data']['bonds'][0]['eligible'], True)

    def test_06_spot_multi_bond_ambiguous_mention_never_hijacks_first_candidate(self) -> None:
        st = None
        m1 = _spot_msg(
            'amb-1',
            '1.12Y(休2) 24蚌高01 253638.SH 私募债 --/1.97* --/2000 AA 【国利】\n'
            '2.56Y 25庐投01 258903.SH 私募债 --/2.24* --/2000 AA 【国利】',
            'received',
            time_idx=1,
        )
        st = process_spot_message(m1, st)['state']
        st = process_spot_message(_spot_msg('amb-2', '24蚌高01 1.98 bid 1000', 'sent', time_idx=2), st)['state']
        st = process_spot_message(_spot_msg('amb-3', '25庐投01 2.25 bid 1000', 'sent', time_idx=3), st)['state']

        # 单句同时点两只在谈债券且无唯一消歧依据 -> 必须标为 UNRESOLVED，绝不串改第一只券
        m4 = _spot_msg('amb-4', '24蚌高01 还是 25庐投01 给我吧', 'sent', time_idx=4)
        out4 = process_spot_message(m4, st)
        self.assertEqual(out4['message_analysis']['attribution_level'], 'UNRESOLVED')
        inqs_after = {i['fields']['bond_name']: i for i in out4['state']['inquiries']}
        self.assertEqual(inqs_after['24蚌高01']['fields']['yield_pct'], 1.98)
        self.assertEqual(inqs_after['24蚌高01']['fields']['volume_wan'], 1000.0)
        self.assertNotEqual(inqs_after['24蚌高01']['status'], 'matched')
        self.assertEqual(inqs_after['25庐投01']['fields']['yield_pct'], 2.25)
        self.assertEqual(inqs_after['25庐投01']['fields']['volume_wan'], 1000.0)

    def test_07_spot_reply_to_deal_confirmation_resolves_dealt_bond_accurately(self) -> None:
        st = None
        st = process_spot_message(
            _spot_msg('rd-1', '1.12Y 24蚌高01 253638.SH --/1.97* --/2000\n2.56Y 25庐投01 258903.SH --/2.24* --/2000', 'received', time_idx=1),
            st,
        )['state']
        st = process_spot_message(_spot_msg('rd-2', '24蚌高01 1.97 bid 2000', 'sent', time_idx=2), st)['state']
        # m3 仅回「成交」（原文不含券名，message_quote_links 记 deal_id bd-...）
        out_deal = process_spot_message(_spot_msg('rd-3', '成交', 'received', time_idx=3), st)
        st = out_deal['state']
        self.assertEqual(len(out_deal['deal_results']), 1)

        # 开启另一只活跃询价 25庐投01 使当前焦点切到 25庐投01
        st = process_spot_message(_spot_msg('rd-4', '25庐投01 2.25 bid 1000', 'sent', time_idx=4), st)['state']

        # 1) 引用 rd-3（「成交」）补充产品户 -> 必须落回 24蚌高01，绝不污染活跃焦点 25庐投01
        out_sup = process_spot_message(
            _spot_msg('rd-5', '放西藏111', 'sent', time_idx=5, reply_to='rd-3'),
            st,
        )
        st = out_sup['state']
        self.assertEqual(out_sup['message_analysis']['attribution_level'], 'L2_REPLY_REFERENCE')
        inqs_by_name = {i['fields']['bond_name']: i for i in st['inquiries']}
        self.assertEqual(inqs_by_name['24蚌高01']['fields']['our_account_raw'], '西藏111')
        self.assertIsNone(inqs_by_name['25庐投01']['fields']['our_account_raw'])

        # 2) 引用 rd-3（「成交」）继续按尾数续询「96再拿1000」 -> 必须以 24蚌高01 (1.97%) 为锚点新开 1.96% 询价
        out_more = process_spot_message(
            _spot_msg('rd-6', '96来1000', 'sent', time_idx=6, reply_to='rd-3'),
            st,
        )
        self.assertEqual(out_more['message_analysis']['attribution_level'], 'L2_REPLY_REFERENCE')
        new_inq = out_more['current_results'][-1]
        self.assertEqual(new_inq['fields']['bond_name'], '24蚌高01')
        self.assertEqual(new_inq['fields']['yield_pct'], 1.96)
        self.assertEqual(new_inq['fields']['volume_wan'], 1000.0)

        # 3) 仅通过外部 reply_context.deals 传入 deal_id（状态无缓存场景）同样能还原债券
        out_rctx = process_spot_message(
            _spot_msg(
                'rd-7',
                '98 bid 1000',
                'sent',
                conv_id='spot-stateless-rctx',
                time_idx=7,
                reply_to='ext-deal-msg-1',
                reply_context={
                    'raw_text': '成交',
                    'deals': [
                        {
                            'deal_id': 'bd-ext-0001',
                            'inquiry_id': None,
                            'bond_code': '253638',
                            'market': 'SH',
                            'bond_name': '24蚌高01',
                            'yield_pct': 1.97,
                        }
                    ],
                },
            ),
            None,
        )
        self.assertEqual(out_rctx['message_analysis']['attribution_level'], 'L2_REPLY_REFERENCE')
        self.assertEqual(out_rctx['current_results'][0]['fields']['bond_code'], '253638')
        self.assertEqual(out_rctx['current_results'][0]['fields']['yield_pct'], 1.98)

    def test_08_repo_raw_message_outbox_first_ordering_retry_and_restart_dedup(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / 'outbox_order.sqlite3'
            store = UnifiedRelationalStore.from_sqlite(db_path)

            events_order: list[str] = []
            fail_db_once = {'active': True}
            # 主线程首次落库走 insert_mq_outbox_record_if_absent（pending + 租约），回写走 finish_mq_outbox_delivery（CAS 释放租约）
            orig_insert = store.insert_mq_outbox_record_if_absent
            orig_finish = store.finish_mq_outbox_delivery

            def _tracked_insert(rec: dict) -> bool:
                if fail_db_once['active']:
                    fail_db_once['active'] = False
                    raise RuntimeError('SIMULATED_DB_WRITE_FAILURE')
                events_order.append(f"db_save:{rec['status']}")
                return orig_insert(rec)

            def _tracked_finish(rec: dict, *, claim_token=None) -> bool:
                events_order.append(f"db_update:{rec['status']}")
                return orig_finish(rec, claim_token=claim_token)

            store.insert_mq_outbox_record_if_absent = _tracked_insert  # type: ignore[method-assign]
            store.finish_mq_outbox_delivery = _tracked_finish  # type: ignore[method-assign]

            delivered_wire: list[tuple[str, str, bytes]] = []

            def _transport(topic: str, pkey: str, raw_bytes: bytes) -> bool:
                # 投递发生时，数据库里必须已经存在 pending 记录！
                in_db = store.find_repo_raw_message_outbox('1001-2002', 'raw-m1')
                self.assertIsNotNone(in_db, 'Outbox row must exist in DB BEFORE Kafka delivery!')
                self.assertEqual(in_db['status'], 'pending')
                events_order.append(f'transport:{topic}')
                delivered_wire.append((topic, pkey, raw_bytes))
                return True

            mq_pub = MqQueuePublisher(db_store=store, transport=_transport)
            hub1 = SessionEngineHub(
                db_store=store,
                mq_publisher=mq_pub,
                spot_engine_driver='bond_parser',
                repo_engine_driver='repo_parser',
                llm_enabled=False,
                start_background_workers=False,
            )
            try:
                raw_payload = {
                    'post_type': 'message',
                    'message_type': 'private',
                    'self_id': '1001',
                    'user_id': '2002',
                    'session_id': '1001-2002',
                    'message_id': 'raw-m1',
                    'message_seq': 1,
                    'time': 1796890000,
                    'raw_text': '7D 1.55 押利率',
                }
                # 第 1 次落库抛错：不得发往 Kafka，且不得污染 _repo_raw_msg_emitted
                with self.assertRaises(RuntimeError):
                    hub1.emit_repo_raw_message_once(raw_payload, session_id='1001-2002', seq_hint=1)
                self.assertEqual(len(delivered_wire), 0)

                # 同进程重试同一条消息：不能被内存去重吞掉，严格按 db_save:pending -> transport -> db_update:published 顺序成功
                recs = hub1.emit_repo_raw_message_once(raw_payload, session_id='1001-2002', seq_hint=1)
                self.assertEqual(len(recs), 1)
                self.assertEqual(recs[0]['status'], 'published')
                self.assertEqual(len(delivered_wire), 1)
                self.assertEqual(
                    events_order,
                    ['db_save:pending', 'transport:huaxia.repo.message', 'db_update:published'],
                )
            finally:
                hub1.close()

            # 模拟进程重启（新建实例，内存去重表为空，甚至 seq_hint 不同）：持久 Outbox 拦截重发，Kafka 仍只有 1 条
            store2 = UnifiedRelationalStore.from_sqlite(db_path)
            mq_pub2 = MqQueuePublisher(db_store=store2, transport=lambda t, k, b: delivered_wire.append((t, k, b)) or True)
            hub2 = SessionEngineHub(
                db_store=store2,
                mq_publisher=mq_pub2,
                spot_engine_driver='bond_parser',
                repo_engine_driver='repo_parser',
                llm_enabled=False,
                start_background_workers=False,
            )
            try:
                recs_after_restart = hub2.emit_repo_raw_message_once(
                    {
                        'post_type': 'message',
                        'message_type': 'private',
                        'self_id': '1001',
                        'user_id': '2002',
                        'session_id': '1001-2002',
                        'message_id': 'raw-m1',
                        'message_seq': 99,
                        'time': 1796890000,
                        'raw_text': '7D 1.55 押利率',
                    },
                    session_id='1001-2002',
                    seq_hint=99,
                )
                self.assertEqual(recs_after_restart, [])
                self.assertEqual(len(delivered_wire), 1)
            finally:
                hub2.close()

    def test_09_ambiguous_fuzzy_tie_clears_top_entity_codes_across_bond_and_repo(self) -> None:
        srv = EsFuzzyService(sync_dir=ROOT / 'datasets' / 'es_sync_samples')
        srv.sync_files_payload(
            [
                {
                    'filename': 'hx_yingmi_bond_es_sync_20261211.txt',
                    'content': (
                        '2025年平局测试债券甲,25平局测试债,880101,IB\n'
                        '2025年平局测试债券乙,25平局测试债,880102,SH\n'
                    ),
                },
                {
                    'filename': 'hx_yingmi_plan_es_sync_20261211.txt',
                    'content': (
                        '华润信托-聚鑫双生7号集合资金信托计划A,聚鑫双生7号,JXSS07A\n'
                        '华润信托-聚鑫双生7号集合资金信托计划B,聚鑫双生7号,JXSS07B\n'
                    ),
                },
            ],
            replace_type=False,
        )

        # 1) lookup_best_entity 平局时 match_status='ambiguous'，顶层编号必须清空
        amb_bond = srv.lookup_best_entity('25平局测试债', ('bond',))
        self.assertIsNotNone(amb_bond)
        self.assertEqual(amb_bond['match_status'], 'ambiguous')
        self.assertEqual(amb_bond['entity_id'], '')
        self.assertEqual(amb_bond['code'], '')
        self.assertEqual(amb_bond['primary_key'], '')
        self.assertEqual({c['code'] for c in amb_bond['ambiguous_candidates']}, {'880101.IB', '880102.SH'})

        # 2) 现券代码补全与业务行：平局简称绝不静默填上第一只债券代码
        identity_risks = []
        c_code, c_name = complete_bond_identity(None, '25平局测试债', fuzzy_service=srv, risks=identity_risks)
        expected_ib = '880101.IB'
        self.assertEqual(c_code, expected_ib)
        self.assertTrue(any('高风险' in reason and expected_ib in reason for reason in identity_risks))
        self.assertEqual(c_name, '25平局测试债')

        spot_msg = _spot_msg('tie-s1', '25平局测试债 2.15 bid 2000', 'sent')
        spot_out = process_spot_message(spot_msg, None)
        b_rows = build_bond_business_rows(spot_out, message=spot_msg, fuzzy_service=srv)
        self.assertEqual(len(b_rows), 1)
        self.assertEqual(b_rows[0]['bond_name'], '25平局测试债')
        self.assertEqual(b_rows[0]['bond_code'], expected_ib)
        self.assertIn('高风险', b_rows[0]['risk_flags_text'])
        self.assertIn(expected_ib, b_rows[0]['risk_flags_text'])

        # 显式构造相反的本地分与 ES 原始分。同分时交换候选顺序，预期也随之交换。
        from unittest.mock import Mock

        other_market = '880102.SH'
        other_ib = other_market.split('.')[0] + '.IB'
        for case, candidates, expected in (
            ('cross-market', [(other_market, 9, 90), (expected_ib, 1, 10)], expected_ib),
            ('highest-es', [(expected_ib, 1, 90), (other_ib, 9, 10)], other_ib),
            ('tie', [(expected_ib, 9, 10), (other_ib, 9, 90)], expected_ib),
            ('tie-reversed', [(other_ib, 9, 10), (expected_ib, 9, 90)], other_ib),
        ):
            with self.subTest(bond_selection=case):
                ranked = Mock(spec_set=['fuzzy_match'])
                ranked.fuzzy_match.return_value = {
                    'matches': [
                        {'entity_type': 'bond', 'short_name': c_name, 'code': code, 'es_score': es, 'score': local}
                        for code, es, local in candidates
                    ]
                }
                rows = build_bond_business_rows(spot_out, message=spot_msg, fuzzy_service=ranked)
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]['bond_code'], expected)
                self.assertEqual(rows[0]['bond_name'], c_name)
                self.assertIn('高风险', rows[0]['risk_flags_text'])
                self.assertIn(expected, rows[0]['risk_flags_text'])

        # 3) 资金解析与 Kafka 报文：平局产品简称只保留原文，绝不写入任一并列候选的编号/主键
        repo_pipe = RepoPipeline(llm_enabled=False, fuzzy_service=srv)
        rm = _repo_msg('tie-r1', '聚鑫双生7号借7D，5000万，1.56%，发海岳信托锦程8号。', 'sent')
        r_resp = repo_pipe.parse({'message': rm, 'state': {}, 'history': []})
        for row in r_resp.business_rows:
            self.assertEqual(row['our_account_code'], '')
        deal_mq = next(x for x in r_resp.mq_messages if x['topic'] == 'huaxia.repo.deal')
        self.assertEqual(deal_mq['payload']['data']['ourProduct'], '聚鑫双生7号')
        self.assertEqual(deal_mq['payload']['data']['ourProductId'], '')


if __name__ == '__main__':
    unittest.main()
