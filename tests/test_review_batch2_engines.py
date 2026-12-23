"""Batch 2 核心引擎回归单测：OCR占位符门控、P0-8~P0-10、P1-5~P1-10（含全量1138条现券语料<80,000字符硬门禁）与P1-13。"""
from __future__ import annotations

import copy
import json
from pathlib import Path
import tempfile
import unittest

from huaxia.context_amendments import am_operations
from huaxia.context_engine import _tenor, apply_events
from huaxia.context_store import ContextStore
from huaxia.context_workflow import contextual_result, prepare_context, prepare_prompt
from huaxia.entity_resolution import match_item_entities, resolve_entity_fragment
from huaxia.source_evidence import numeric_source_values, tokenize_financial
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import (
    _our_institution_tier,
    parse_deal_tickets,
    parse_market_quotes,
    resolve_delivery_date,
)
from huaxia.spot_bond_workflow import (
    finalize_spot_context,
    prepare_spot_context,
    prepare_spot_prompt,
)

ROOT = Path(__file__).resolve().parents[1]
SPOT_CONTRACT = json.loads((ROOT / 'schemas/spot-bond-contract.json').read_text(encoding='utf-8'))


def _mm_msg(mid: str, raw_text: str, direction: str = 'sent', time_s: str = '10:00:00', **extra) -> dict:
    base = {
        'message_id': mid,
        'source_account_id': 'huaxia-mm-acc',
        'conversation_id': 'conv-batch2-mm',
        'sender_id': 'huaxia-mm-acc' if direction == 'sent' else 'peer-trader',
        'message_direction': direction,
        'message_time': f'2026-12-08T{time_s}+08:00',
        'raw_text': raw_text,
        'content_type': 'text',
        'source_text_complete': True,
    }
    base.update(extra)
    return base


class ReviewBatch2EnginesTests(unittest.TestCase):
    def test_00_pic_placeholder_ocr_gate_in_spot_and_context_workflows(self):
        # 含占位符的图文需先转录，坏转录不可只解析剩余正文。
        spot_msg = {
            'message_id': 'ocr-pic-spot-1',
            'conversation_id': 'conv-ocr-pic-spot',
            'content_type': 'text',
            'message_direction': 'received',
            'raw_text': '请看最新盘口 [/pic/quote_board.png]',
        }
        pre_spot = prepare_spot_context(json.dumps(spot_msg, ensure_ascii=False), images_present=True)
        self.assertEqual((pre_spot['fast'], pre_spot['image_mode']), ('no', 'yes'))

        def check_caption(original, pre, prepare, prompt):
            missing = prepare(json.dumps(original), images_present=False)
            self.assertEqual((missing['fast'], missing['image_mode']), ('yes', 'no'))
            for bad in (None, '', '   ', '{', '{}'):
                with self.subTest(domain=prompt.__name__, missing=bad is None):
                    out = missing if bad is None else prompt(
                        pre['message_json'], pre['state_json'], ocr_output=bad,
                        security_base_state_json=pre['security_base_state_json'],
                    )
                    if bad is not None:
                        self.assertEqual(out['security_blocked'], 'yes')
                        self.assertFalse(out['payload_json'])
                    self.assertEqual(out['processing_status'], 'ok')
                    result = json.loads(out['result_json'])
                    self.assertEqual(result['message_analysis']['ignored_reason'], 'MEDIA_CAPTION')
                    self.assertFalse(any(result.get(k) for k in (
                        'issues', 'business_rows', 'deal_results', 'quote_results',
                        'amendment_results', 'entity_lookup_requests', 'collateral_results',
                    )))
                    state = json.loads(out['state_json'])
                    self.assertIn(original['message_id'], state['seen_message_ids'])
                    self.assertFalse(any(state.get(k) for k in ('inquiries', 'quotes', 'deals')))

        def assert_combined(original, pre, out):
            caption = json.loads(pre['message_json'])['raw_text']
            parsed = json.loads(out['message_json'])
            self.assertTrue(caption)
            self.assertNotIn('[/pic/', caption.lower())
            self.assertEqual(parsed['source_raw_text'], original['raw_text'])
            self.assertEqual(parsed['ocr_status'], 'ok')
            self.assertTrue(parsed['ocr_text_normalized'])
            self.assertEqual(parsed['raw_text'], caption + '\n' + parsed['ocr_text_normalized'])

        check_caption(spot_msg, pre_spot, prepare_spot_context, prepare_spot_prompt)
        # 占位符之外没有文字的原图，转录失败仍须展示诊断。
        pure_spot = dict(spot_msg, raw_text='[/pic/ocr-only.png]')
        pre_pure_spot = prepare_spot_context(json.dumps(pure_spot), images_present=True)
        for empty_ocr in ('', '   '):
            # 有文字的图文消息：空转录不阻断、不当成注入，只用原文字继续解析；坏转录不进 payload，并记 OCR_FAILED
            failed_spot = prepare_spot_prompt(
                pre_pure_spot['message_json'],
                pre_pure_spot['state_json'],
                ocr_output=empty_ocr,
                security_base_state_json=pre_pure_spot['security_base_state_json'],
            )
            # 纯图没有可用转录，保留诊断及原文。
            self.assertEqual(failed_spot['security_blocked'], 'yes')
            self.assertEqual(failed_spot['payload_json'], '')
            self.assertEqual(failed_spot['processing_status'], 'needs_clarification')
            failed = json.loads(failed_spot['result_json'])
            self.assertIn({'message_id': 'ocr-pic-spot-1', 'code': 'OCR_FAILED'}, failed['issues'])
            self.assertFalse(any(failed.get(k) for k in ('business_rows', 'current_results', 'quote_results', 'deal_results')))
            cleared = json.loads(failed_spot['message_json'])
            self.assertEqual(cleared['ocr_status'], 'failed')
            self.assertEqual(cleared['raw_text'], '')
            self.assertEqual(cleared['source_raw_text'], pure_spot['raw_text'])
            # 强制进入复核分支也应保持原缺失提示，不能由模型补造交易。
            fin_failed = finalize_spot_context(
                '{"events":[]}',
                failed_spot['message_json'],
                pre_pure_spot['state_json'],
                security_base_state_json=pre_pure_spot['security_base_state_json'],
            )
            self.assertEqual(fin_failed['processing_status'], 'needs_clarification')
            self.assertIn(
                {'message_id': 'ocr-pic-spot-1', 'code': 'OCR_FAILED'},
                json.loads(fin_failed['result_json'])['issues'],
            )

        ok_spot = prepare_spot_prompt(
            pre_spot['message_json'],
            pre_spot['state_json'],
            ocr_output='{"transcription": "242580017.IB 25农行永续债01BC 2.23 ofr 5000"}',
            security_base_state_json=pre_spot['security_base_state_json'],
        )
        self.assertEqual(ok_spot['security_blocked'], 'no')
        self.assertIn('25农行永续债01BC', json.loads(ok_spot['payload_json'])['message']['raw_text'])
        self.assertEqual(json.loads(ok_spot['message_json'])['ocr_status'], 'ok')
        self.assertNotIn(spot_msg['raw_text'], json.loads(ok_spot['payload_json'])['message']['raw_text'])
        assert_combined(spot_msg, pre_spot, ok_spot)

        # 资金也区分图文消息和纯图。纯图缺少转录响应时保留原诊断。
        mm_pic = _mm_msg('ocr-pic-mm-1', '麻烦看下截图报价 [/pic/mm_quote.jpg]', direction='received')
        pre_mm = prepare_context(json.dumps(mm_pic, ensure_ascii=False), images_present=True)
        self.assertEqual((pre_mm['fast'], pre_mm['image_mode']), ('no', 'yes'))

        check_caption(mm_pic, pre_mm, prepare_context, prepare_prompt)
        pure_mm = dict(mm_pic, raw_text='[/pic/ocr-only.png]')
        pre_pure_mm = prepare_context(json.dumps(pure_mm), images_present=True)
        for empty_ocr in ('', '   '):
            blocked_mm = prepare_prompt(
                pre_pure_mm['message_json'],
                pre_pure_mm['state_json'],
                ocr_output=empty_ocr,
                security_base_state_json=pre_pure_mm['security_base_state_json'],
            )
            self.assertEqual(blocked_mm['security_blocked'], 'yes')
            self.assertEqual(blocked_mm['processing_status'], 'security_blocked')
            res_mm = json.loads(blocked_mm['result_json'])
            self.assertEqual(res_mm['security']['rule_ids'], ['OCR_TRANSCRIPTION_MISSING'])

        # 纯图有转录响应但内容损坏时，资金保留 OCR_FAILED 诊断。
        bad_mm = prepare_prompt(
            pre_pure_mm['message_json'], pre_pure_mm['state_json'], ocr_output='{',
            security_base_state_json=pre_pure_mm['security_base_state_json'],
        )
        self.assertEqual(bad_mm['processing_status'], 'needs_clarification')
        self.assertIn({'message_id': mm_pic['message_id'], 'code': 'OCR_FAILED'},
                      json.loads(bad_mm['result_json'])['issues'])

        ok_mm = prepare_prompt(
            pre_mm['message_json'],
            pre_mm['state_json'],
            ocr_output='{"transcription": "出7D 5000万 1.65%"}',
            security_base_state_json=pre_mm['security_base_state_json'],
        )
        self.assertEqual(ok_mm['security_blocked'], 'no')
        assert_combined(mm_pic, pre_mm, ok_mm)

    def test_p0_8_collateral_not_mutated_on_apply_events_rollback_and_context_store_commits(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = ContextStore(Path(tmp) / 'inbox.sqlite')
            try:
                m1 = _mm_msg('m1', '甲产品借7D 5000万 1.65%，对手乙方户', time_s='09:00:00')
                m2 = _mm_msg(
                    'm2',
                    '再借7D 3000万，另外麻烦帮我验券：\n102483781.IB 24新华水力MTN001 5000万',
                    time_s='09:05:00',
                )
                store.ingest([m1, m2])

                # 提交 m1 正常建态
                claim1 = store.claim()
                out1 = contextual_result(
                    {
                        'events': [{
                            'event_type': 'open',
                            'fields': {
                                'our_account_raw': '甲产品',
                                'counterparty_account_raw': '乙方户',
                                'funding_direction': '借',
                                'tenor': '7D',
                                'amount_wan': 5000,
                                'rate_pct': 1.65,
                            },
                        }],
                    },
                    json.dumps(claim1['message'], ensure_ascii=False),
                    json.dumps(claim1['state'], ensure_ascii=False),
                )
                resp1 = json.loads(out1['result_json'])
                resp1['state'] = json.loads(out1['state_json'])
                store.commit_result(claim1, resp1, elapsed_seconds=0.01)
                row1 = store.db.execute('SELECT status FROM messages WHERE message_id=?', ('m1',)).fetchone()
                self.assertEqual(row1['status'], 'processed')

                # m2 混合回购+验券：模型返回的回购事件含未接地数字 99999 触发 apply_events 回滚
                claim2 = store.claim()
                out2 = contextual_result(
                    {
                        'events': [{
                            'event_type': 'open',
                            'fields': {'funding_direction': '借', 'tenor': '7D', 'amount_wan': 99999},
                        }],
                        'collateral_items': [{
                            'kind': 'COLLATERAL_REQUEST',
                            'evidence_text': claim2['message']['raw_text'],
                            'bond_items': [{'bond_code': '102483781', 'market': 'IB', 'face_amount_wan': 5000}],
                        }],
                    },
                    json.dumps(claim2['message'], ensure_ascii=False),
                    json.dumps(claim2['state'], ensure_ascii=False),
                )
                resp2 = json.loads(out2['result_json'])
                resp2['state'] = json.loads(out2['state_json'])
                self.assertEqual(resp2['processing_status'], 'needs_clarification')
                self.assertEqual(resp2['state'].get('collateral_records', []), [])
                self.assertNotIn('m2', resp2['state'].get('collateral_seen_ids', []))

                # ContextStore.commit_result 不得抛 STATE_VERSION_INVALID
                store.commit_result(claim2, resp2, elapsed_seconds=0.01)
                row2 = store.db.execute('SELECT status FROM messages WHERE message_id=?', ('m2',)).fetchone()
                self.assertEqual(row2['status'], 'needs_review')
            finally:
                store.close()

    def test_p0_9_regex_word_boundaries_across_cn_en_and_digits(self):
        # 1) spot_bond_context: "2.05ofr 2000"、"我ofr 2.05 2000"、"1.5e给我"、"2.25 5k吧"、"好的done了"
        r_ofr1 = process_spot_message({
            'message_id': 'b-ofr-1',
            'conversation_id': 'conv-b-ofr-1',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 2.05ofr 2000',
        })
        self.assertEqual(r_ofr1['current_results'][0]['fields']['our_direction'], 'ofr')
        self.assertEqual(r_ofr1['current_results'][0]['fields']['yield_pct'], 2.05)
        self.assertEqual(r_ofr1['current_results'][0]['fields']['volume_wan'], 2000.0)

        r_ofr2 = process_spot_message({
            'message_id': 'b-ofr-2',
            'conversation_id': 'conv-b-ofr-2',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 我ofr 2.05 2000',
        })
        self.assertEqual(r_ofr2['current_results'][0]['fields']['our_direction'], 'ofr')
        self.assertEqual(r_ofr2['current_results'][0]['fields']['yield_pct'], 2.05)
        self.assertEqual(r_ofr2['current_results'][0]['fields']['volume_wan'], 2000.0)

        r_vol1 = process_spot_message({
            'message_id': 'b-vol-1',
            'conversation_id': 'conv-b-vol-1',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 1.5e给我',
        })
        f_vol1 = r_vol1['current_results'][0]['fields']
        self.assertEqual(f_vol1['volume_wan'], 15000.0)
        self.assertIsNone(f_vol1['yield_pct'])

        r_vol2 = process_spot_message({
            'message_id': 'b-vol-2',
            'conversation_id': 'conv-b-vol-2',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 2.25 5k吧',
        })
        f_vol2 = r_vol2['current_results'][0]['fields']
        self.assertEqual(f_vol2['yield_pct'], 2.25)
        self.assertEqual(f_vol2['volume_wan'], 5000.0)
        self.assertEqual(f_vol2['our_direction_source'], 'default_bid')

        # P0-10 红线：无显式方向的 default_bid 禁止成交；对有明确方向的 r_ofr1 验证「好的done了」词边界
        r_done = process_spot_message({
            'message_id': 'b-done-2',
            'conversation_id': 'conv-b-ofr-1',
            'message_direction': 'received',
            'raw_text': '好的done了',
        }, r_ofr1['state'])
        self.assertIn('MATCH_CONFIRM', r_done['message_intents'])
        self.assertEqual(r_done['current_results'][0]['status'], 'matched')
        self.assertEqual(len(r_done['deal_results']), 1)

        # 2) spot_bond_parser: 中文紧邻买入/卖出 及 单边盘口紧邻 ofr/bid/双边
        deals_buy, _ = parse_deal_tickets('【国利】1)买入 3.5Y 102484556.IB 24河钢股MTN001 2.15 2000 12.23+0')
        self.assertEqual(len(deals_buy), 1)
        self.assertEqual(deals_buy[0]['our_direction'], 'bid')

        deals_sell, _ = parse_deal_tickets('【国利】1)卖出 3.5Y 102484556.IB 24河钢股MTN001 2.15 2000 12.23+0')
        self.assertEqual(len(deals_sell), 1)
        self.assertEqual(deals_sell[0]['our_direction'], 'ofr')

        mq_adj, _ = parse_market_quotes('3.5Y 102484556.IB 24河钢股MTN001 AAA 2.15bid 2000 中债估值:2.16')
        self.assertEqual(len(mq_adj), 1)
        self.assertEqual(mq_adj[0]['quote_side'], 'bid')
        self.assertEqual(mq_adj[0]['bid_yield_pct'], 2.15)

        # 3) context_amendments: "利率加5bp吧" 与 "这笔加5 bp吧" 只调 rate_pct，绝不误加 amount_wan
        seeded = prepare_context(json.dumps(_mm_msg('q-bp', '出7D 5000万 1.80%'), ensure_ascii=False))
        for idx, txt in enumerate(('利率加5bp吧', '这笔加5 bp吧'), 1):
            with self.subTest(txt=txt):
                out_bp = prepare_context(
                    json.dumps(_mm_msg(f'am-bp-{idx}', txt, reply_to_message_id='q-bp'), ensure_ascii=False),
                    seeded['state_json'],
                )
                res_bp = json.loads(out_bp['result_json'])
                cand = res_bp['amendment_results'][0]['candidate_fields']
                self.assertEqual(cand['amount_wan'], 5000)
                self.assertAlmostEqual(cand['rate_pct'], 1.85, places=6)

        # 4) source_evidence: "单笔低于5000万+2.5bp吧" 的 2.5 不进入 rate_pct；券码紧接中文仍识别为 bond_code
        self.assertEqual(numeric_source_values('单笔低于5000万+2.5bp吧', 'rate_pct'), [])
        self.assertEqual(numeric_source_values('单笔低于5000万+2.5bp吧', 'amount_wan'), [5000.0])
        toks = tokenize_financial('032400991.IB通过')
        self.assertEqual(toks[0]['type'], 'bond_code')
        self.assertEqual(toks[0]['text'], '032400991.IB')

    def test_p0_10_institution_tier_priority_and_external_counterparty_protection(self):
        self.assertEqual(_our_institution_tier('华夏理财'), 2)
        self.assertEqual(_our_institution_tier('中国理财'), 2)
        self.assertEqual(_our_institution_tier('中诚信托汇鑫69号'), 1)
        for ext_name in ('东兴证券', '诺德基金', '西藏银行', '外贸金融租赁', '招银理财聚鑫1号', '信银理财', '兴银理财'):
            with self.subTest(ext_name=ext_name):
                self.assertEqual(_our_institution_tier(ext_name), 0)

        d1, _ = parse_deal_tickets('【国利】 3.5Y 102483880.IB 24上饶国资MTN001 2.56 2000 12.04+0 华夏理财 出给 东兴证券')
        self.assertEqual(len(d1), 1)
        self.assertEqual(d1[0]['our_direction'], 'ofr')
        self.assertEqual(d1[0]['counterparty_name'], '东兴证券')

        d2, _ = parse_deal_tickets('【国利】 3.5Y 102483880.IB 24上饶国资MTN001 2.56 2000 12.04+0 华夏理财 出给 招银理财聚鑫1号')
        self.assertEqual(len(d2), 1)
        self.assertEqual(d2[0]['our_direction'], 'ofr')
        self.assertEqual(d2[0]['counterparty_name'], '招银理财聚鑫1号')

        d3, _ = parse_deal_tickets('【平安】1) 4.44Y+N 242580011 25工行永续债01BC 2.26行权 2000 12.04+0 信银理财 出给 中国理财')
        self.assertEqual(len(d3), 1)
        self.assertEqual(d3[0]['our_direction'], 'bid')
        self.assertEqual(d3[0]['counterparty_name'], '信银理财')

    def test_p1_5_amendment_clarification_resolution_lifts_deadlock_into_final_results(self):
        m_open = _mm_msg('p15-m1', '甲产品出7D 1亿 1.50%', time_s='09:00:00')
        st0 = apply_events(
            m_open,
            None,
            [{
                'event_type': 'open',
                'fields': {
                    'our_account_raw': '甲产品',
                    'funding_direction': '出',
                    'tenor': '7D',
                    'amount_wan': 10000,
                    'rate_pct': 1.50,
                },
            }],
        )['state']

        # 2026-12-11 口径 M4：明确、带数值、目标唯一的修改直接生效。会话里只有一张询价时「我加2000w」不再进入复核阻断态，
        # 直接 confirmed 并进入 final_results（旧断言“needs_clarification / final 为空”按 M4 作废）。
        # 增量修改直接生效：业务已确认 2026-12-11。
        out_mod = prepare_context(
            json.dumps(_mm_msg('p15-m2', '我加2000w', time_s='09:05:00'), ensure_ascii=False),
            json.dumps(st0, ensure_ascii=False),
        )
        res_mod = json.loads(out_mod['result_json'])
        self.assertEqual(res_mod['current_results'][0]['status'], 'confirmed')
        self.assertEqual(res_mod['current_results'][0]['fields']['amount_wan'], 12000)
        self.assertEqual([x['fields']['amount_wan'] for x in res_mod['final_results']], [12000])
        self.assertEqual(res_mod['business_records'][0]['review_status'], 'not_required')
        self.assertEqual(res_mod['amendment_results'][0]['processing_status'], 'applied')

        # 复核死锁与解除的原语义保留：目标不唯一（两张在谈询价、未点名）时修改进入阻断态
        st1 = apply_events(
            _mm_msg('p15-m1b', '乙产品出14D 5000万 1.60%', time_s='09:01:00'),
            st0,
            [{
                'event_type': 'open',
                'fields': {'our_account_raw': '乙产品', 'funding_direction': '出', 'tenor': '14D', 'amount_wan': 5000, 'rate_pct': 1.60},
            }],
        )['state']
        out_amb = prepare_context(
            json.dumps(_mm_msg('p15-m2b', '我加2000w', time_s='09:05:00'), ensure_ascii=False),
            json.dumps(st1, ensure_ascii=False),
        )
        res_amb = json.loads(out_amb['result_json'])
        self.assertEqual(res_amb['processing_status'], 'needs_clarification')
        self.assertTrue(all(x['status'] == 'needs_clarification' for x in res_amb['current_results']))
        self.assertEqual(res_amb['final_results'], [])

        # 普通 ACK 不得自动解除复核
        out_ack = prepare_context(
            json.dumps(_mm_msg('p15-m3', '收到', time_s='09:06:00'), ensure_ascii=False),
            out_amb['state_json'],
        )
        res_ack = json.loads(out_ack['result_json'])
        self.assertEqual(res_ack['final_results'], [])
        self.assertTrue(all(x['status'] == 'needs_clarification' for x in res_ack['current_results']))

        # 显式澄清确认（resolve_issues=True）：正常解除死锁变为 confirmed 并进入 final_results
        st_ack = json.loads(out_ack['state_json'])
        iid = next(i['inquiry_id'] for i in st_ack['inquiries'] if i['fields']['our_account_raw'] == '甲产品')
        m_confirm = _mm_msg('p15-m4', '甲产品确认按1.2亿执行', time_s='09:10:00')
        out_res = contextual_result(
            {'events': [{'event_type': 'update', 'target_id': iid, 'fields': {'amount_wan': 12000}, 'resolve_issues': True}]},
            json.dumps(m_confirm, ensure_ascii=False),
            out_ack['state_json'],
        )
        res_final = json.loads(out_res['result_json'])
        self.assertEqual(res_final['processing_status'], 'ok')
        jia = next(x for x in res_final['current_results'] if x['inquiry_id'] == iid)
        self.assertEqual(jia['status'], 'confirmed')
        self.assertEqual(len(res_final['final_results']), 1)
        self.assertEqual(res_final['final_results'][0]['fields']['amount_wan'], 12000)
        jia_rec = next(b for b in res_final['business_records'] if b['fields'].get('our_account_raw') == '甲产品')
        self.assertEqual(jia_rec['review_status'], 'not_required')
        st_final = json.loads(out_res['state_json'])
        rec_saved = next(r for r in st_final['business_quotes'].values() if r.get('entity_id') == iid)
        self.assertNotIn('baseline_fields', rec_saved)
        self.assertNotIn('review_status', next(i for i in st_final['inquiries'] if i['inquiry_id'] == iid))

    def test_p1_6_spot_l1_l2_disambiguation_and_deal_ticket_exact_code_matching(self):
        # 1) L1 同别名同区间多锚点 + 价格尾数消歧（"农行二级 21来2k" -> 命中 2.21* 的 03A）
        r_batch_ag = process_spot_message({
            'message_id': 'ag-m1',
            'conversation_id': 'conv-p16-l1',
            'message_direction': 'received',
            'raw_text': (
                '4.54Y+5Y 232580016.IB 25农行二级资本债01A AAA --/2.18* --/3000 中债估值:2.185\n'
                '4.79Y+5Y 232580035.IB 25农行二级资本债03A AAA --/2.21* --/4000 中债估值:2.211'
            ),
        })
        r_reply_ag = process_spot_message({
            'message_id': 'ag-m2',
            'conversation_id': 'conv-p16-l1',
            'message_direction': 'sent',
            'raw_text': '农行二级 21来2k',
        }, r_batch_ag['state'])
        self.assertEqual(r_reply_ag['message_analysis']['attribution_level'], 'L1_EXPLICIT_BOND')
        self.assertEqual(len(r_reply_ag['current_results']), 1)
        self.assertEqual(r_reply_ag['current_results'][0]['fields']['bond_code'], '232580035')
        self.assertEqual(r_reply_ag['current_results'][0]['fields']['bond_name'], '25农行二级资本债03A')
        self.assertEqual(r_reply_ag['current_results'][0]['fields']['yield_pct'], 2.21)
        self.assertEqual(r_reply_ag['current_results'][0]['fields']['volume_wan'], 2000.0)

        # 2) L2 引用 3 只券批量消息：价格尾数 "2575点2k" 精准消歧 vs 无价格无券名返回 UNRESOLVED
        r_batch3 = process_spot_message({
            'message_id': 'b3-m1',
            'conversation_id': 'conv-p16-l2',
            'message_direction': 'received',
            'raw_text': (
                '2.62Y+N 242380013.IB 23建行永续债01 1.99*/1.985* --/3000\n'
                '4.44Y+N 242580011.IB 25工行永续债01BC 2.26*/2.2575* --/2000\n'
                '1Y 112693944.IB 26广州银行CD043 1.51*/1.505* --/10000'
            ),
        })
        r_l2_unresolved = process_spot_message({
            'message_id': 'b3-m2-amb',
            'conversation_id': 'conv-p16-l2',
            'message_direction': 'sent',
            'reply_to_message_id': 'b3-m1',
            'raw_text': '点2k',
        }, copy.deepcopy(r_batch3['state']))
        self.assertEqual(r_l2_unresolved['message_analysis']['attribution_level'], 'NONE')
        self.assertEqual(r_l2_unresolved['current_results'], [])

        r_l2_ok = process_spot_message({
            'message_id': 'b3-m2-ok',
            'conversation_id': 'conv-p16-l2',
            'message_direction': 'sent',
            'reply_to_message_id': 'b3-m1',
            'raw_text': '2575点2k',
        }, r_batch3['state'])
        self.assertEqual(r_l2_ok['message_analysis']['attribution_level'], 'L2_REPLY_REFERENCE')
        self.assertEqual(len(r_l2_ok['current_results']), 1)
        self.assertEqual(r_l2_ok['current_results'][0]['fields']['bond_code'], '242580011')
        self.assertEqual(r_l2_ok['current_results'][0]['fields']['yield_pct'], 2.2575)
        self.assertEqual(r_l2_ok['current_results'][0]['fields']['volume_wan'], 2000.0)

        # 3) _ingest_deal_ticket：彻底杜绝 22农行永续债01 误核销 25农行永续债01BC
        r_inq25 = process_spot_message({
            'message_id': 'dt-m1',
            'conversation_id': 'conv-p16-deal',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC bid 2.23 5000',
        })
        r_deal22 = process_spot_message({
            'message_id': 'dt-m2',
            'conversation_id': 'conv-p16-deal',
            'message_direction': 'received',
            'raw_text': '【平安】1) 1.5Y+N 2228011.IB 22农行永续债01 1.79行权 5000 12.19+0 兴银理财 出给 中国理财',
        }, r_inq25['state'])
        self.assertEqual(len(r_deal22['deal_results']), 1)
        self.assertIsNone(r_deal22['deal_results'][0]['inquiry_id'])
        self.assertEqual(r_deal22['current_results'][0]['status'], 'inquiring')
        self.assertEqual(r_deal22['current_results'][0]['fields']['filled_volume_wan'], 0.0)

    def test_p1_7_bilateral_sides_withdrawn_cleanup_net_price_and_unit_volumes(self):
        # 1) 交错双边带单位 "2.26* 2k / 2.25* 3k" + 我方回复 "给你吧" -> ofr 读对手 Bid 侧 2.26 / 2000，不重复累加版本
        r_bi = process_spot_message({
            'message_id': 'p17-m1',
            'conversation_id': 'conv-p17-bi',
            'message_direction': 'received',
            'raw_text': '4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26* 2k / 2.25* 3k 中债估值:2.2306/2.5500 行权/到期',
        })
        qf = r_bi['quote_results'][0]['fields']
        self.assertEqual(qf['bid_yield_pct'], 2.26)
        self.assertEqual(qf['bid_volume_wan'], 2000.0)
        self.assertEqual(qf['ofr_yield_pct'], 2.25)
        self.assertEqual(qf['ofr_volume_wan'], 3000.0)
        self.assertIsNone(qf['exercise_flag'])

        r_take_ofr = process_spot_message({
            'message_id': 'p17-m2',
            'conversation_id': 'conv-p17-bi',
            'message_direction': 'sent',
            'raw_text': '给你吧',
        }, r_bi['state'])
        self.assertEqual(len(r_take_ofr['current_results']), 1)
        self.assertEqual(len(r_take_ofr['message_items']), 1)
        inq_ofr = r_take_ofr['current_results'][0]
        self.assertEqual(inq_ofr['version'], 1)
        self.assertEqual(inq_ofr['status'], 'matched')
        self.assertEqual(inq_ofr['fields']['our_direction'], 'ofr')
        self.assertEqual(inq_ofr['fields']['yield_pct'], 2.26)
        self.assertEqual(inq_ofr['fields']['volume_wan'], 2000.0)

        # 2) "2.26* 2000 / 2.25* 50kw" 与 正式成交单 "3kw" 及 "到期" 提取
        mq_50kw, _ = parse_market_quotes('4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26* 2000 / 2.25* 50kw 到期')
        self.assertEqual(len(mq_50kw), 1)
        self.assertEqual(mq_50kw[0]['ofr_volume_wan'], 50000.0)
        self.assertEqual(mq_50kw[0]['exercise_flag'], '到期')

        dt_3kw, _ = parse_deal_tickets('【国利】1) 买入 346D+NY 102484556.IB 24河钢股MTN001 2.15行权 3kw 12.23+0 天风证券 出给 中国理财')
        self.assertEqual(len(dt_3kw), 1)
        self.assertEqual(dt_3kw[0]['volume_wan'], 3000.0)
        self.assertEqual(dt_3kw[0]['our_direction'], 'bid')

        # 3) 对手撤边为 "--" 清空旧盘口与锚点，且同向单边行情不污染我方买单 counter_yield_pct
        r_w1 = process_spot_message({
            'message_id': 'w-m1',
            'conversation_id': 'conv-p17-withdraw-side',
            'message_direction': 'received',
            'sender_id': 'broker-a',
            'raw_text': '4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26* 2000 / 2.25* 3000',
        })
        r_w2 = process_spot_message({
            'message_id': 'w-m2',
            'conversation_id': 'conv-p17-withdraw-side',
            'message_direction': 'sent',
            'raw_text': '25工行永续债01BC 2.27 bid 2000',
        }, r_w1['state'])
        self.assertEqual(r_w2['current_results'][0]['fields']['counter_yield_pct'], 2.25)

        r_w3 = process_spot_message({
            'message_id': 'w-m3',
            'conversation_id': 'conv-p17-withdraw-side',
            'message_direction': 'received',
            'sender_id': 'broker-a',
            'raw_text': '4.44Y+N 242580011.IB 25工行永续债01BC AAA 2.26* 2000 / -- --',
        }, r_w2['state'])
        qf_w3 = r_w3['quote_results'][0]['fields']
        self.assertEqual(qf_w3['bid_yield_pct'], 2.26)
        self.assertIsNone(qf_w3['ofr_yield_pct'])
        self.assertIsNone(qf_w3['ofr_volume_wan'])
        anc_w3 = r_w3['state']['bond_anchors']['CODE:242580011']
        self.assertIsNone(anc_w3['ofr_yield_pct'])
        self.assertIsNone(anc_w3['ofr_volume_wan'])
        # 我方买单 counter_yield_pct 绝不被对手同向 bid 2.26 污染
        self.assertNotEqual(r_w3['current_results'][0]['fields']['counter_yield_pct'], 2.26)
        self.assertIsNone(r_w3['current_results'][0]['fields']['counter_yield_pct'])

        # 4) 净价报价 NET_PRICE 与 net_price 修改追踪，以及 q_cancel / 表格行情标准字段齐全
        r_np1 = process_spot_message({
            'message_id': 'np-1',
            'conversation_id': 'conv-p17-np',
            'message_direction': 'sent',
            'raw_text': '24蚌高01 净价99.85 bid 2000',
        })
        self.assertEqual(r_np1['current_results'][0]['fields']['net_price'], 99.85)
        self.assertEqual(r_np1['current_results'][0]['fields']['price_notation'], 'NET_PRICE')

        r_np2 = process_spot_message({
            'message_id': 'np-2',
            'conversation_id': 'conv-p17-np',
            'message_direction': 'sent',
            'raw_text': '24蚌高01 净价99.90 bid 2000',
        }, r_np1['state'])
        self.assertEqual(len(r_np2['amendment_results']), 1)
        self.assertEqual(r_np2['amendment_results'][0]['operations'][0]['field'], 'net_price')
        self.assertEqual(r_np2['amendment_results'][0]['operations'][0]['old_value'], 99.85)
        self.assertEqual(r_np2['amendment_results'][0]['operations'][0]['new_value'], 99.90)

        expected_q_keys = set(SPOT_CONTRACT['quote_fields'])
        r_qcancel = process_spot_message({
            'message_id': 'qc-1',
            'conversation_id': 'conv-p17-qc',
            'message_direction': 'received',
            'raw_text': 'REF! 102481924.IB 24宏河控股MTN003 bid 2.33%',
        })
        self.assertTrue(expected_q_keys <= set(r_qcancel['quote_results'][0]['fields'].keys()))

        tab_q, _ = parse_market_quotes('期限 债券代码 债券名称 量 ofr\n2Y 243899.SH 华能YK18 1000 1.71')
        r_tab = process_spot_message({
            'message_id': 'tab-1',
            'conversation_id': 'conv-p17-tab',
            'message_direction': 'received',
            'raw_text': '期限 债券代码 债券名称 量 ofr\n2Y 243899.SH 华能YK18 1000 1.71',
        })
        self.assertIn('net_price', tab_q[0])
        self.assertTrue(expected_q_keys <= set(r_tab['quote_results'][0]['fields'].keys()))

    def test_p1_8_money_and_spot_amendment_and_cancel_boundaries(self):
        # 1) 资金 context_amendments：同字段一致 delta+set 自动合并；利率 "涨0.05%" (delta) vs "涨到1.85%" (set)
        seed_4800 = prepare_context(json.dumps(_mm_msg('m4800', '出7D 4800万 1.80%'), ensure_ascii=False))
        out_merge = prepare_context(
            json.dumps(_mm_msg('m5450', '还是这笔，再增加650万，总计5450万', reply_to_message_id='m4800'), ensure_ascii=False),
            seed_4800['state_json'],
        )
        res_merge = json.loads(out_merge['result_json'])
        am_merge = res_merge['amendment_results'][0]
        self.assertTrue(am_merge['applied_to_candidate'])
        self.assertEqual(am_merge['candidate_fields']['amount_wan'], 5450.0)
        self.assertNotIn('MULTIPLE_OPERATIONS_FOR_FIELD', am_merge['issues'])

        out_rate_delta = prepare_context(
            json.dumps(_mm_msg('m-rdelta', '利率涨0.05%', reply_to_message_id='m4800'), ensure_ascii=False),
            seed_4800['state_json'],
        )
        res_rdelta = json.loads(out_rate_delta['result_json'])
        self.assertAlmostEqual(res_rdelta['amendment_results'][0]['candidate_fields']['rate_pct'], 1.85, places=6)

        out_rate_set = prepare_context(
            json.dumps(_mm_msg('m-rset', '利率涨到1.85%', reply_to_message_id='m4800'), ensure_ascii=False),
            seed_4800['state_json'],
        )
        res_rset = json.loads(out_rate_set['result_json'])
        self.assertAlmostEqual(res_rset['amendment_results'][0]['candidate_fields']['rate_pct'], 1.85, places=6)

        # 2) 资金 context_engine：ON -> 1D 与中文撤单证据词
        self.assertEqual(_tenor('ON'), '1D')
        out_on = prepare_context(json.dumps(_mm_msg('m-on', '出ON 5000万 1.50%'), ensure_ascii=False))
        self.assertEqual(json.loads(out_on['result_json'])['quote_results'][0]['fields']['tenor'], '1D')

        st_inq = apply_events(
            _mm_msg('c-open', '甲产品借7D 3000万 1.60%'),
            None,
            [{'event_type': 'open', 'fields': {'our_account_raw': '甲产品', 'funding_direction': '借', 'tenor': '7D', 'amount_wan': 3000, 'rate_pct': 1.60}}],
        )['state']
        for idx, kw in enumerate(('这笔撤单', '撤了', '作废', '不用了'), 1):
            cancelled = apply_events(
                _mm_msg(f'c-{idx}', kw, time_s=f'10:0{idx}:00'),
                copy.deepcopy(st_inq),
                [{'event_type': 'cancel', 'target_id': st_inq['inquiries'][0]['inquiry_id']}],
            )
            self.assertEqual(cancelled['current_results'][0]['status'], 'cancelled')

        # 3) 现券显式中文撤单、多活跃项裸撤单 AMBIGUOUS_CANCEL_TARGET 与 [withdraw msg] 非成交单撤回
        r_sc1 = process_spot_message({
            'message_id': 'sc-1',
            'conversation_id': 'conv-sc-1',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 2.23 bid 5000',
        })
        r_sc2 = process_spot_message({
            'message_id': 'sc-2',
            'conversation_id': 'conv-sc-1',
            'message_direction': 'sent',
            'raw_text': '25农行永续债01BC 2.20 bid 撤单',
        }, r_sc1['state'])
        self.assertEqual(r_sc2['message_intents'], ['CANCEL'])
        self.assertEqual(r_sc2['current_results'], [])
        self.assertEqual(r_sc2['state']['inquiries'][0]['status'], 'cancelled')

        # 多条活跃报价下裸发 "REF!" / "报价作废" -> AMBIGUOUS_CANCEL_TARGET + needs_clarification，拒绝全清
        r_multi = process_spot_message({
            'message_id': 'amb-1',
            'conversation_id': 'conv-sc-amb',
            'message_direction': 'received',
            'raw_text': (
                '1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 【国利】\n'
                '2.56Y 25庐投01 258903.SH 私募债 2.26* -- / 2.24* 2000 AA 【国利】'
            ),
        })
        for bare_cancel in ('REF!', '报价作废', '这笔撤单'):
            with self.subTest(bare_cancel=bare_cancel):
                r_amb = process_spot_message({
                    'message_id': f'amb-2-{bare_cancel}',
                    'conversation_id': 'conv-sc-amb',
                    'message_direction': 'received',
                    'raw_text': bare_cancel,
                }, copy.deepcopy(r_multi['state']))
                self.assertEqual(r_amb['processing_status'], 'needs_clarification')
                self.assertIn({'message_id': f'amb-2-{bare_cancel}', 'code': 'AMBIGUOUS_CANCEL_TARGET'}, r_amb['issues'])
                self.assertTrue(all(q['status'] == 'active' for q in r_amb['state']['quotes']))

        # 系统撤回副本仅留忽略原因。明确业务撤单仍走上方验证。
        r_wq1 = process_spot_message({
            'message_id': 'wq-1',
            'conversation_id': 'conv-wq',
            'message_direction': 'received',
            'raw_text': '1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 【国利】',
        })
        r_wq2 = process_spot_message({
            'message_id': 'wq-2',
            'conversation_id': 'conv-wq',
            'message_direction': 'received',
            'raw_text': '[withdraw msg]1.12Y(休2) 24蚌高01 253638.SH 私募债 1.99* -- / 1.97* 2000 AA 【国利】',
        }, r_wq1['state'])
        self.assertEqual(r_wq2['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(r_wq2['state']['quotes'], r_wq1['state']['quotes'])
        self.assertFalse(any(r_wq2.get(k) for k in ('quote_results', 'amendment_results', 'deal_results', 'withdrawn_results')))

        r_wi1 = process_spot_message({
            'message_id': 'wi-1',
            'conversation_id': 'conv-wi',
            'message_direction': 'sent',
            'raw_text': '242580017.IB 25农行永续债01BC 2.23 bid 5000',
        })
        r_wi2 = process_spot_message({
            'message_id': 'wi-2',
            'conversation_id': 'conv-wi',
            'message_direction': 'sent',
            'raw_text': '[withdraw msg]242580017.IB 25农行永续债01BC 2.23 bid 5000',
        }, r_wi1['state'])
        self.assertEqual(r_wi2['message_analysis']['ignored_reason'], 'WITHDRAWN_COPY')
        self.assertEqual(r_wi2['state']['inquiries'], r_wi1['state']['inquiries'])
        self.assertFalse(any(r_wi2.get(k) for k in ('quote_results', 'amendment_results', 'deal_results', 'withdrawn_results')))

    def test_p1_9_entity_resolution_field_type_scoping_and_bare_bond_code_match(self):
        snapshot = {
            'version': 'snap-batch2-v1',
            'records': [
                {
                    'entity_id': 'acc-1',
                    'entity_type': 'account',
                    'name': '青林3号专户',
                    'aliases': ['青林3号'],
                    'reviewed': True,
                    'version': 1,
                    'metadata': {'active': True},
                },
                {
                    'entity_id': 'prod-1',
                    'entity_type': 'product',
                    'name': '青林3号理财产品',
                    'aliases': ['青林3号', '仅产品简称'],
                    'reviewed': True,
                    'version': 1,
                    'metadata': {'active': True},
                },
                {
                    'entity_id': 'bond-1',
                    'entity_type': 'bond',
                    'name': '24新华水力MTN001',
                    'aliases': [],
                    'reviewed': True,
                    'version': 1,
                    'metadata': {'active': True, 'bond_code': '102483781'},
                },
            ],
        }
        matches, ver = match_item_entities(
            [{
                'our_account_raw': '青林3号',
                'counterparty_account_raw': '仅产品简称',
                'bond_items': [{'bond_code': '102483781'}],
            }],
            snapshot,
        )
        self.assertEqual(ver, 'snap-batch2-v1')
        by_field = {m['field']: m for m in matches}

        # 字段作用域锁定 account 后排除同名 product 歧义
        self.assertEqual(by_field['our_account_raw']['match_status'], 'matched')
        self.assertEqual(by_field['our_account_raw']['entity_id'], 'acc-1')

        # 目标类型 unmatched 但其他类型精确命中 -> 保留 FIELD_ENTITY_TYPE_CONFLICT 复核审计
        self.assertEqual(by_field['counterparty_account_raw']['match_status'], 'review_required')
        self.assertEqual(by_field['counterparty_account_raw']['reasons'], ['FIELD_ENTITY_TYPE_CONFLICT'])

        # 明确 bond 作用域下的唯一已审核纯券码精确匹配 -> matched（不再降级为 CODE_SYSTEM_REQUIRED）
        self.assertEqual(by_field['bond_items.0.bond_code']['match_status'], 'matched')
        self.assertEqual(by_field['bond_items.0.bond_code']['entity_id'], 'bond-1')

        # 无 entity_type 的自由文本调用保持原 CODE_SYSTEM_REQUIRED 行为不变
        free_code = resolve_entity_fragment('102483781', snapshot)
        self.assertEqual(free_code['match_status'], 'review_required')
        self.assertEqual(free_code['reasons'], ['CODE_SYSTEM_REQUIRED'])

    def test_p1_13_delivery_date_overflow_protection_and_cross_year_inference(self):
        self.assertIsNone(resolve_delivery_date('12.23+9999999999', '2026-12-23T10:00:00'))
        self.assertIsNone(resolve_delivery_date('T+9999999999', '2026-12-23T10:00:00'))
        self.assertIsNone(resolve_delivery_date('12.23+367', '2026-12-23T10:00:00'))

        # 年末发次年 1 月交割（12月 -> 01.02+0 => 次年1月2日）
        fwd = resolve_delivery_date('01.02+0', '2026-12-30T15:00:00')
        self.assertIsNotNone(fwd)
        self.assertEqual(fwd['delivery_date'], '2027-01-02')
        self.assertEqual(fwd['delivery_date_cn'], '次年1月2日')

        # 年初回溯上年 12 月交割（1月 -> 12.31+0 => 2026-12-31）
        back = resolve_delivery_date('12.31+0', '2027-01-02T09:30:00')
        self.assertIsNotNone(back)
        self.assertEqual(back['delivery_date'], '2026-12-31')
        self.assertEqual(back['delivery_date_full_cn'], '2026年12月31日')

    def test_p1_10_all_1138_real_spot_messages_strictly_under_80000_chars(self):
        messages_path = ROOT / 'datasets/spot_bond/messages.jsonl'
        messages = [
            json.loads(ln)
            for ln in messages_path.read_text(encoding='utf-8').splitlines()
            if ln.strip()
        ]
        self.assertEqual(len(messages), 1138)

        states_by_conv: dict[str, str] = {}
        violations: list[tuple[str, str, int]] = []
        for msg in messages:
            cid = str(msg['conversation_id'])
            prev_state_json = states_by_conv.get(cid, '{}')
            out = prepare_spot_context(json.dumps(msg, ensure_ascii=False), prev_state_json)
            states_by_conv[cid] = out['state_json']
            for field_name, val in out.items():
                if isinstance(val, str) and len(val) >= 80000:
                    violations.append((str(msg['message_id']), field_name, len(val)))
            if out['fast'] == 'no' and out['image_mode'] == 'no':
                prompt_out = prepare_spot_prompt(
                    out['message_json'],
                    out['state_json'],
                    security_base_state_json=out['security_base_state_json'],
                )
                for field_name, val in prompt_out.items():
                    if isinstance(val, str) and len(val) >= 80000:
                        violations.append((str(msg['message_id']), f'prompt.{field_name}', len(val)))

        self.assertEqual(violations, [], f'发现超过 80,000 字符上限的字段: {violations[:5]}')


if __name__ == '__main__':
    unittest.main()
