"""2026-12-21 现券规则、身份、压缩、ReDoS 与管线回归验收测试（覆盖 P0-2/P0-6/P0-7/P1-6..12/P2-1..5）。"""
from __future__ import annotations

import copy
from datetime import datetime, timedelta
import json
import time
import unittest

from huaxia.bond_parser.pipeline import BondParserError, BondPipeline
from huaxia.identity import (
    classify_institution_tier,
    has_explicit_own_institution_evidence,
    normalize_identity_profile,
)
from huaxia.spot_bond_context import (
    _TICKET_ADMIN_LINE,
    _business_date,
    _compact_spot_state,
    _counterparty_names_compatible,
    _norm_settlement_key,
    _ticket_institution,
    process_spot_message,
)
from huaxia.spot_bond_parser import (
    _PRICE_CLASS_RE,
    _SPOT_MARKED_CASH_RE,
    _TICKET_AGREEMENT,
    _TICKET_TRANSFER,
    _parse_ref_date_and_year,
    _ticket_contacts,
    _ticket_party_matches,
    extract_price_form_token,
    parse_deal_tickets,
)
from huaxia.spot_bond_workflow import (
    _build_master_data_index,
    _ensure_state_under_limit,
    _reference_candidates,
    prepare_spot_context,
)
from huaxia.workflow_wire import loads_workflow_object


def _msg(
    mid: str,
    text: str,
    direction: str = 'received',
    *,
    conv: str = 'spot-20261221',
    msg_time: str = '2026-12-21T09:30:00+08:00',
    **extra,
) -> dict:
    base = {
        'message_id': mid,
        'conversation_id': conv,
        'conversation_type': 'single',
        'source_account_id': 'local-acct',
        'sender_id': 'our-trader' if direction == 'sent' else 'peer-trader',
        'message_direction': direction,
        'message_time': msg_time,
        'content_type': 'text',
        'raw_text': text,
        'source_text_complete': True,
        'counterparty_name': '模拟联系人',
        'identity_profile': normalize_identity_profile({'enable_test_mask_aliases': False}),
    }
    base.update(extra)
    return base


class TestP02CompactionAndPreview(unittest.TestCase):
    def test_p0_2_90_bond_quote_packs_without_overflow_and_preserves_followup(self) -> None:
        # 构造 95 只带丰富别名生成的银行永续/国开行情单条批量消息
        lines = [
            f'{250100 + i}.IB 25农行永续债{i:02d} 2.{(i % 80) + 10:02d}/2.{(i % 80) + 15:02d} 1000/2000'
            for i in range(1, 96)
        ]
        m1 = _msg('m-95', '\n'.join(lines), 'received', conv='stress-95-bonds')
        out = prepare_spot_context(m1, state_json='{}')
        self.assertEqual(out['processing_status'], 'ok')
        self.assertLessEqual(len(out['state_json']), 72000)
        self.assertLessEqual(len(out['result_json']), 74999)

        restored = loads_workflow_object(out['state_json'], 'state')
        self.assertGreaterEqual(len(restored['quotes']), 90)
        self.assertGreaterEqual(len(restored['bond_anchors']), 90)

        # 下一轮按债券简称继续询价，验证剥离 aliases 后 load_spot_state 自动重建别名仍可命中
        m2 = _msg('m-96', '250105.IB bid 2.15 1000', 'sent', conv='stress-95-bonds', msg_time='2026-12-21T09:31:00+08:00')
        out2 = prepare_spot_context(m2, state_json=out['state_json'])
        self.assertEqual(out2['processing_status'], 'ok')
        self.assertLessEqual(len(out2['state_json']), 72000)
        res2 = loads_workflow_object(out2['result_json'], 'result')
        self.assertTrue(any((i.get('fields') or {}).get('bond_code') == '250105' for i in res2['current_results']))

    def test_p0_2_160_deal_single_day_session_packs_without_overflow_and_keeps_identity(self) -> None:
        base_dt = datetime(2026, 12, 21, 9, 0, 0)
        state = process_spot_message(_msg('d0', '你好', 'received', conv='stress-160-deals', msg_time='2026-12-21T09:00:00+08:00'))['state']
        for i in range(1, 161):
            t_inq = (base_dt + timedelta(seconds=i * 3)).strftime('%Y-%m-%dT%H:%M:%S+08:00')
            t_deal = (base_dt + timedelta(seconds=i * 3 + 1)).strftime('%Y-%m-%dT%H:%M:%S+08:00')
            mid_q = f'mq-{i:03d}'
            mid_d = f'md-{i:03d}'
            code = str(260000 + i)
            name = f'25农行永续债{i:03d}'
            qid = f'sq-s-{i:03d}'
            iid = f'si-s-{i:03d}'
            did = f'bd-s-{i:03d}'
            agr = f'61{i:04d}'
            state['seen_message_ids'].extend([mid_q, mid_d])
            state['sources'][mid_q] = {
                'message_id': mid_q, 'message_time': t_inq, 'message_direction': 'sent',
                'raw_text': f'{code}.IB {name} 2.35 bid 1000 ' + ('补充说明备注' * 25),
            }
            state['sources'][mid_d] = {
                'message_id': mid_d, 'message_time': t_deal, 'message_direction': 'received',
                'raw_text': f'【国利】1) {code}.IB {name} 2.35 1000 12.21+0 桐舟银行 出给 华夏理财 约定号【{agr}】 ' + ('附注' * 25),
            }
            state['quotes'].append({
                'quote_id': qid, 'version': 1, 'status': 'superseded', 'source_message_id': mid_q,
                'source_message_ids': [mid_q], 'evidence_text': '行情原文' * 40,
                'fields': {'bond_code': code, 'market': 'IB', 'bond_name': name, 'ofr_yield_pct': 2.35, 'ofr_volume_wan': 1000.0},
            })
            state['inquiries'].append({
                'inquiry_id': iid, 'business_quote_id': f'sqi-s-{i:03d}', 'version': 2, 'status': 'filled',
                'deal_locked': True, 'created_message_id': mid_q, 'updated_message_id': mid_d,
                'source_message_ids': [mid_q, mid_d], 'related_quote_ids': [qid],
                'fields': {
                    'bond_code': code, 'market': 'IB', 'bond_name': name, 'our_direction': 'bid',
                    'yield_pct': 2.35, 'volume_wan': 1000.0, 'filled_volume_wan': 1000.0, 'remaining_volume_wan': 0.0,
                },
            })
            state['deals'].append({
                'deal_id': did, 'version': 1, 'inquiry_id': iid, 'quote_id': qid,
                'credited_volume_wan': 1000.0, 'status': 'confirmed', 'trade_day': '2026-12-21',
                'source_message_id': mid_d, 'confirmation_stage': 'broker_ticket',
                'confirmation_chain': [{'stage': 'broker_ticket', 'message_id': mid_d}],
                'evidence_text': f'【国利】1) {code}.IB {name} 2.35 1000 12.21+0 桐舟银行 出给 华夏理财 约定号【{agr}】',
                'fields': {
                    'agreement_no': agr, 'bond_code': code, 'market': 'IB', 'bond_name': name,
                    'our_direction': 'bid', 'yield_pct': 2.35, 'volume_wan': 1000.0,
                    'counterparty_name': '桐舟银行', 'counterparty_from_session': False,
                    'seller_raw': '桐舟银行', 'buyer_raw': f'华夏合盈{i}号',
                    'our_account_raw': f'华夏合盈{i}号', 'settlement_raw': '12.21+0',
                    'price_form': '收益率', 'price_display': '2.35', 'our_direction_cn': '买入(收券)',
                },
            })
            state['message_quote_links'][mid_q] = [qid, iid]
            state['message_quote_links'][mid_d] = [did, iid]
            state['bond_anchors'][f'CODE:{code}'] = {
                'bond_key': f'CODE:{code}', 'bond_code': code, 'market': 'IB', 'bond_name': name,
                'aliases': [code, f'{code}.IB', name, f'农行永续{i:03d}', f'农业银行永续债{i:03d}'],
                'last_quote_id': qid, 'last_inquiry_id': iid, 'last_yield_pct': 2.35, 'turn_seq': i,
            }
        state['turn_seq'] = 321
        state['last_message_id'] = 'md-160'

        # 1) 验证 _compact_spot_state 不会因当日 160 笔已确认成交而传递钉死 160 条已结案询价/原行情，且总长可控
        compacted = _compact_spot_state(copy.deepcopy(state), current_mid='md-160', max_chars=70000)
        compacted_str = json.dumps(compacted, ensure_ascii=False, separators=(',', ':'))
        self.assertLessEqual(len(compacted_str), 70000)
        restored = loads_workflow_object(compacted, 'state')
        self.assertEqual(len(restored['deals']), 160)
        self.assertLess(len(restored['inquiries']), 25)
        self.assertLess(len(restored['quotes']), 25)

        # 2) 验证 _ensure_state_under_limit 直接打包（含未压缩状态）同样不抛 WORKFLOW_STATE_TOO_LARGE
        packed_str = _ensure_state_under_limit(copy.deepcopy(state), current_mid='md-160', max_chars=72000)
        self.assertLessEqual(len(packed_str), 72000)

        # 3) 验证经压缩后的第 1 笔成交仍能按约定号查重、改量及触发 DEAL_AGREEMENT_REUSED
        dup_m = _msg(
            'm-dup-1',
            '【国利】1) 260001.IB 25农行永续债001 2.35 1000 12.21+0 桐舟银行 出给 华夏合盈1号 约定号【610001】',
            'received', conv='stress-160-deals', msg_time='2026-12-21T14:00:00+08:00',
        )
        out_dup = prepare_spot_context(dup_m, state_json=compacted_str)
        self.assertLessEqual(len(out_dup['state_json']), 72000)
        res_dup = loads_workflow_object(out_dup['result_json'], 'result')
        self.assertFalse(res_dup['deal_results'])

        amend_m = _msg(
            'm-amend-1',
            '约定号【610001】成交量改为1500万',
            'sent', conv='stress-160-deals', msg_time='2026-12-21T14:00:30+08:00',
        )
        out_amend = prepare_spot_context(amend_m, state_json=out_dup['state_json'])
        self.assertLessEqual(len(out_amend['state_json']), 72000)
        st_amend = loads_workflow_object(out_amend['state_json'], 'state')
        d1_after = next(d for d in st_amend['deals'] if d['deal_id'] == 'bd-s-001')
        self.assertEqual(d1_after['fields']['volume_wan'], 1500.0)

        reuse_m = _msg(
            'm-reuse-1',
            '【国利】1) 260001.IB 25农行永续债001 2.45 1500 12.21+0 桐舟银行 出给 华夏合盈1号 约定号【610001】',
            'received', conv='stress-160-deals', msg_time='2026-12-21T14:01:00+08:00',
        )
        out_reuse = prepare_spot_context(reuse_m, state_json=out_amend['state_json'])
        res_reuse = loads_workflow_object(out_reuse['result_json'], 'result')
        self.assertIn('DEAL_AGREEMENT_REUSED', [x.get('code') for x in res_reuse['issues']])


class TestP06SpotReDoS(unittest.TestCase):
    def test_p0_6_redos_ticket_transfer_fast(self) -> None:
        samples = [
            '甲银行 联系人' + ' ' * 400 + 'x',
            '甲银行, ' + ', ' * 150 + '联系人' + ' ' * 250 + 'x',
            '甲银行 联系人 张三' + ' ' * 400 + 'x',
            '甲银行 联系人：张三 QT' + ' ' * 400 + 'x',
            '甲银行' + ' ' * 500 + 'x',
            'a' + '联系人' * 120,
        ]
        for s in samples:
            t0 = time.perf_counter()
            _TICKET_TRANSFER.search(s)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 50.0, f'_TICKET_TRANSFER slow ({elapsed_ms:.1f}ms) on len={len(s)}')

    def test_p0_6_redos_price_class_and_marked_cash_fast(self) -> None:
        samples = [
            '净价' + ' ' * 400 + 'x',
            ('净价' + ' ' * 80) * 5 + 'x',
            '100' + ' ' * 400 + 'x',
            '100 净价' + ' ' * 400 + 'x',
            'CNY  净价  报价  价格  ' * 15 + 'x',
            '100 净价' + ' : ' * 120 + 'x',
        ]
        for s in samples:
            t0 = time.perf_counter()
            list(_PRICE_CLASS_RE.finditer(s))
            list(_SPOT_MARKED_CASH_RE.finditer(s))
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 50.0, f'price regex slow ({elapsed_ms:.1f}ms) on len={len(s)}')

    def test_p0_6_redos_ticket_admin_line_5000_digits_fast(self) -> None:
        samples = [
            '1' * 5000,
            '固定收益部 ' + '9' * 5000,
            '9' * 5000 + ' 123456',
        ]
        for s in samples:
            t0 = time.perf_counter()
            _TICKET_ADMIN_LINE.search(s)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.assertLess(elapsed_ms, 50.0, f'_TICKET_ADMIN_LINE slow ({elapsed_ms:.1f}ms) on len={len(s)}')


class TestP07ContinuationOralUnnumberedTicket(unittest.TestCase):
    def test_p0_7_continuation_inquiry_oral_done_and_unnumbered_ticket(self) -> None:
        for inst in ('', '桐舟银行'):
            for side_kw, cont_kw, parties in (
                ('bid', '继续要', '桐舟银行 出给 华夏理财'),
                ('ofr', '继续出', '华夏理财 出给 桐舟银行'),
            ):
                with self.subTest(institution=inst, side=side_kw):
                    extra = {'counterparty_institution': inst} if inst else {}
                    conv = f'p07-{side_kw}-{bool(inst)}'
                    r1 = process_spot_message(_msg('c1', f'259936.SH 25溪舟06 2.38 {side_kw} 1600', 'sent', conv=conv, msg_time='2026-12-21T09:30:01+08:00', **extra))
                    r2 = process_spot_message(_msg('c2', f'【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 {parties}', 'received', conv=conv, msg_time='2026-12-21T09:30:02+08:00', **extra), r1['state'])
                    self.assertEqual(len(r2['state']['deals']), 1)
                    bd1_id = r2['state']['deals'][0]['deal_id']
                    self.assertEqual(r2['state']['inquiries'][0]['fields']['filled_volume_wan'], 1600.0)

                    r3 = process_spot_message(_msg('c3', f'259936.SH 25溪舟06 {cont_kw} 1600 2.38 {side_kw}', 'sent', conv=conv, msg_time='2026-12-21T09:30:03+08:00', **extra), r2['state'])
                    self.assertEqual(len(r3['state']['inquiries']), 2)
                    si2_id = r3['state']['inquiries'][1]['inquiry_id']

                    r4 = process_spot_message(_msg('c4', 'done', 'received', conv=conv, msg_time='2026-12-21T09:30:04+08:00', **extra), r3['state'])
                    self.assertEqual(len(r4['state']['deals']), 2)
                    bd2 = r4['state']['deals'][1]
                    self.assertEqual(bd2['confirmation_stage'], 'oral_done')
                    self.assertEqual(bd2['inquiry_id'], si2_id)

                    r5 = process_spot_message(_msg('c5', f'【国利】2) 259936.SH 25溪舟06 2.38 1600 12.21+0 {parties}', 'received', conv=conv, msg_time='2026-12-21T09:30:05+08:00', **extra), r4['state'])
                    self.assertNotIn('DEAL_AMEND_TARGET_CONFLICT', [x.get('code') for x in r5['issues']])
                    self.assertEqual(len(r5['state']['deals']), 2)
                    self.assertEqual(len(r5['deal_results']), 1)
                    self.assertEqual(r5['deal_results'][0]['deal_id'], bd2['deal_id'])
                    self.assertNotEqual(r5['deal_results'][0]['deal_id'], bd1_id)
                    self.assertEqual(r5['deal_results'][0]['confirmation_stage'], 'broker_ticket')
                    self.assertEqual(r5['deal_results'][0]['status'], 'confirmed')
                    si2_after = next(i for i in r5['state']['inquiries'] if i['inquiry_id'] == si2_id)
                    self.assertEqual(si2_after['fields']['filled_volume_wan'], 1600.0)
                    self.assertEqual(si2_after['status'], 'filled')

                    # 重复回单不再建第三笔也不重复核量
                    r6 = process_spot_message(_msg('c6', f'【国利】2) 259936.SH 25溪舟06 2.38 1600 12.21+0 {parties}', 'received', conv=conv, msg_time='2026-12-21T09:30:06+08:00', **extra), r5['state'])
                    self.assertEqual(len(r6['state']['deals']), 2)
                    self.assertFalse(r6['deal_results'])


class TestP16DealProductConflictE2E(unittest.TestCase):
    def test_p1_6_oral_to_broker_ticket_product_conflict_emits_issue_and_keeps_oral_product(self) -> None:
        conv = 'p16-product-conflict'
        r1 = process_spot_message(_msg('p1', '259936.SH 25溪舟06 2.38 bid 1600 放华夏合盈1号', 'sent', conv=conv, msg_time='2026-12-21T09:30:01+08:00'))
        r2 = process_spot_message(_msg('p2', 'done', 'received', conv=conv, msg_time='2026-12-21T09:30:02+08:00'), r1['state'])
        oral_deal = r2['state']['deals'][0]
        self.assertEqual(oral_deal['confirmation_stage'], 'oral_done')
        self.assertEqual(oral_deal['fields']['our_account_raw'], '华夏合盈1号')

        r3 = process_spot_message(
            _msg('p3', '【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏合盈99号', 'received', conv=conv, msg_time='2026-12-21T09:30:03+08:00'),
            r2['state'],
        )
        codes = [x.get('code') for x in r3['issues']]
        self.assertIn('DEAL_PRODUCT_CONFLICT', codes)
        conflict_issue = next(x for x in r3['issues'] if x.get('code') == 'DEAL_PRODUCT_CONFLICT')
        self.assertIn(oral_deal['deal_id'], conflict_issue.get('related_deal_ids') or [])
        self.assertEqual(len(r3['state']['deals']), 2)
        kept_oral = next(d for d in r3['state']['deals'] if d['deal_id'] == oral_deal['deal_id'])
        split_deal = next(d for d in r3['state']['deals'] if d['deal_id'] != oral_deal['deal_id'])
        self.assertEqual(kept_oral['fields']['our_account_raw'], '华夏合盈1号')
        self.assertEqual(split_deal['fields']['our_account_raw'], '华夏合盈99号')
        self.assertIsNone(split_deal.get('inquiry_id'))
        self.assertEqual(r3['state']['inquiries'][0]['fields']['filled_volume_wan'], 0.0)

    def test_p1_6_same_number_shorthand_still_confirms_oral_deal(self) -> None:
        conv = 'p16-same-num'
        r1 = process_spot_message(_msg('p1', '259936.SH 25溪舟06 2.38 bid 1600 放合盈1号', 'sent', conv=conv, msg_time='2026-12-21T09:30:01+08:00'))
        r2 = process_spot_message(_msg('p2', 'done', 'received', conv=conv, msg_time='2026-12-21T09:30:02+08:00'), r1['state'])
        oral_id = r2['state']['deals'][0]['deal_id']
        r3 = process_spot_message(
            _msg('p3', '【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏合盈1号', 'received', conv=conv, msg_time='2026-12-21T09:30:03+08:00'),
            r2['state'],
        )
        self.assertNotIn('DEAL_PRODUCT_CONFLICT', [x.get('code') for x in r3['issues']])
        self.assertEqual(len(r3['state']['deals']), 1)
        self.assertEqual(r3['state']['deals'][0]['deal_id'], oral_id)
        self.assertEqual(r3['state']['deals'][0]['fields']['our_account_raw'], '华夏合盈1号')


class TestP17ToP111RulesAndIdentity(unittest.TestCase):
    def test_p1_7_cjk_left_boundary_and_channel_wrapped_own_product(self) -> None:
        prof = normalize_identity_profile({'enable_test_mask_aliases': False})
        for positive in ('发华夏理财户', '请华夏理财确认', '与华夏理财成交', '帮华夏理财问下', '发华理户', '给华夏理财', '请华理确认', '与华理成交'):
            self.assertTrue(has_explicit_own_institution_evidence(positive, prof), positive)
        for negative in ('华夏银行', '发华夏银行户', '华夏基金', '请华夏基金确认', '华夏久盈', '华夏人寿', '华夏', '发华夏户', '中华理财', '华理银行', '华理证券', '华理工'):
            self.assertFalse(has_explicit_own_institution_evidence(negative, prof), negative)

        self.assertEqual(classify_institution_tier('外贸信托-华夏理财清溪29号', prof), 2)
        self.assertEqual(classify_institution_tier('外贸信托-华夏理财清溪29号A', prof), 2)
        self.assertEqual(classify_institution_tier('外贸信托-华夏理财清溪一号', prof), 2)
        self.assertEqual(classify_institution_tier('外贸信托-招商1号', prof), 0)
        self.assertEqual(classify_institution_tier('中信信托1号', prof), 0)
        self.assertEqual(classify_institution_tier('外贸信托-华夏银行1号', prof), 0)

    def test_p1_8_business_date_beijing_timezone_and_epoch(self) -> None:
        self.assertEqual(_business_date({'message_time': '2026-12-20T15:59:00Z'}), '2026-12-20')
        self.assertEqual(_business_date({'message_time': '2026-12-20T16:00:00Z'}), '2026-12-21')
        self.assertEqual(_business_date({'message_time': '2026-12-21T00:05:00+08:00'}), '2026-12-21')
        self.assertEqual(_business_date({'message_time': '2026-12-20T16:06:00Z'}), '2026-12-21')
        self.assertEqual(_business_date({'message_time': '2026-12-20 23:59:00'}), '2026-12-20')
        self.assertEqual(_business_date({'message_time': '2026-12-20'}), '2026-12-20')
        self.assertEqual(_business_date({'message_time': 1797782400000}), '2026-12-21')
        self.assertEqual(_business_date({'message_time': '1797782400000'}), '2026-12-21')
        self.assertEqual(_business_date({'message_time': 1797782400}), '2026-12-21')

        d_ref, yr_ref = _parse_ref_date_and_year('2026-12-20T16:00:00Z')
        self.assertEqual((d_ref.isoformat(), yr_ref), ('2026-12-21', 2026))
        d_ms, yr_ms = _parse_ref_date_and_year(1797782400000)
        self.assertEqual((d_ms.isoformat(), yr_ms), ('2026-12-21', 2026))
        self.assertEqual(_norm_settlement_key('今天+0', '2026-12-20T16:00:00Z'), ('12.21', 0))

    def test_p1_9_subsidiary_institution_and_counterparty_compatibility(self) -> None:
        self.assertEqual(
            _ticket_institution({'counterparty_name': '远湾证券资产管理1号', 'counterparty_account_raw': '远湾证券资产管理1号'}),
            '远湾证券资产管理',
        )
        self.assertEqual(
            _ticket_institution({'counterparty_name': '远湾银行理财1号', 'counterparty_account_raw': '远湾银行理财1号'}),
            '远湾银行理财',
        )
        self.assertTrue(_ticket_party_matches('招商基金', '招商基金管理有限公司'))
        self.assertFalse(_ticket_party_matches('远湾证券', '远湾证券资产管理'))
        self.assertFalse(_counterparty_names_compatible('国信', '交银国信'))
        self.assertTrue(_counterparty_names_compatible('兴银理财', '兴银理财有限责任公司'))

    def test_p1_10_ticket_contacts_proxy_exclusion_and_qq_parens(self) -> None:
        prof = normalize_identity_profile({
            'enable_test_mask_aliases': False,
            'own_traders': [{'uin': '991102', 'name': '辛样乙', 'enabled': True, 'is_test': False}],
        })
        base = '0115+0 123457.IB 26榆杉01 1500万 净价99.712\n卖出方：甲岸信托汇鑫9号'
        for proxy_tail in ('，代发 辛样乙 QT991102', '（代理） 辛样乙 QT991102', '，中介 辛样乙 QT991102', '，经纪：辛样乙 QT991102'):
            line = f'{base}{proxy_tail}\n买入方：乙野信托班公7号'
            self.assertEqual(_ticket_contacts(line, prof), set(), proxy_tail)
            deals, _ = parse_deal_tickets(line, identity_profile=prof)
            self.assertEqual(len(deals), 1)
            self.assertIsNone(deals[0]['our_direction'], proxy_tail)

        for qq_tail in ('，联系人：辛样乙(3007984368)', '，联系人：辛样乙（3007984368）'):
            line = f'{base}{qq_tail}\n买入方：乙野信托班公7号'
            self.assertEqual(_ticket_contacts(line, prof), {'卖'}, qq_tail)
            deals, _ = parse_deal_tickets(line, identity_profile=prof)
            self.assertEqual(deals[0]['our_direction'], 'ofr', qq_tail)

    def test_p1_11_correction_headers_and_block_propagation(self) -> None:
        conv = 'p11-corr'
        t1 = '【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏理财'
        t2 = '【国利】2) 259937.SH 25溪舟07 2.45 2000 12.21+0 桐舟银行 出给 华夏理财'
        s1 = process_spot_message(_msg('k1', t1, 'received', conv=conv, msg_time='2026-12-21T09:30:01+08:00'))['state']
        d1_id = s1['deals'][0]['deal_id']

        # 1) 【更正】前缀
        r_b = process_spot_message(_msg('k2', '【更正】259936.SH 25溪舟06 2.38 1800 12.21+0 桐舟银行 出给 华夏理财', 'received', conv=conv, msg_time='2026-12-21T09:30:02+08:00'), s1)
        self.assertEqual(len(r_b['state']['deals']), 1)
        self.assertEqual(r_b['state']['deals'][0]['deal_id'], d1_id)
        self.assertEqual(r_b['state']['deals'][0]['fields']['volume_wan'], 1800.0)

        # 2) 1) 更正：前缀
        r_n = process_spot_message(_msg('k3', '1) 更正：259936.SH 25溪舟06 2.38 1900 12.21+0 桐舟银行 出给 华夏理财', 'received', conv=conv, msg_time='2026-12-21T09:30:03+08:00'), r_b['state'])
        self.assertEqual(len(r_n['state']['deals']), 1)
        self.assertEqual(r_n['state']['deals'][0]['fields']['volume_wan'], 1900.0)

        # 3) 独立更正块头传播给块内全部连续单据
        s2 = process_spot_message(_msg('k4', t2, 'received', conv=conv, msg_time='2026-12-21T09:30:04+08:00'), r_n['state'])['state']
        self.assertEqual(len(s2['deals']), 2)
        d2_id = s2['deals'][1]['deal_id']
        block = (
            '更正：\n'
            '1) 259936.SH 25溪舟06 2.38 1700 12.21+0 桐舟银行 出给 华夏理财\n'
            '2) 259937.SH 25溪舟07 2.45 2500 12.21+0 桐舟银行 出给 华夏理财'
        )
        r_blk = process_spot_message(_msg('k5', block, 'received', conv=conv, msg_time='2026-12-21T09:30:05+08:00'), s2)
        self.assertEqual(len(r_blk['state']['deals']), 2)
        by_id = {d['deal_id']: d['fields']['volume_wan'] for d in r_blk['state']['deals']}
        self.assertEqual(by_id, {d1_id: 1700.0, d2_id: 2500.0})


class TestP112PipelineOverlayAndDirection(unittest.TestCase):
    def test_p1_12_workflow_rows_overlay_bond_code_and_risk_flags(self) -> None:
        raw_out = process_spot_message(_msg('ocr-1', '25国开05 2.05 ofr 3000', 'received', conv='ocr-pipe'))
        raw_out['business_rows'] = [{
            'intent_category': '行情',
            'sub_intent': '对方发布行情',
            'quote_id': raw_out['quote_results'][0]['quote_id'],
            'bond_name': '25国开05',
            'bond_code': '',
            'risk_flags': [],
            'risk_flags_text': '',
        }]
        raw_out['message_analysis'] = {**raw_out.get('message_analysis', {}), 'ocr_text_normalized': '25国开05 2.05 ofr 3000'}

        class _FakeDsl:
            def execute_spot_bond(self, msg, state, history):
                return copy.deepcopy(raw_out), 'test-dsl'

        class _FakeFuzzy:
            def resolve_corpus_entities(self, domain, msg, res):
                return {
                    'bond_lookup': {
                        '25国开05': {'code': '250205.IB', 'short_name': '25国开05', 'market': 'IB'},
                    },
                    'risk_flags': [
                        {'source': 'bond_identity', 'target_ref': raw_out['quote_results'][0]['quote_id'], 'code': 'BOND_MULTI_MARKET', 'reason': '跨市场核对 250205.IB'},
                    ],
                    'es_warnings': [],
                }

        pipe = BondPipeline(dsl_executor=_FakeDsl())
        self.addCleanup(pipe.close)
        resp = pipe.parse(
            {'message': {'message_id': 'ocr-1', 'conversation_id': 'ocr-pipe', 'raw_text': '', 'content_type': 'image', 'message_direction': 'received'}},
            fuzzy_service=_FakeFuzzy(),
        )
        self.assertEqual(len(resp.business_rows), 1)
        self.assertEqual(resp.business_rows[0]['bond_code'], '250205.IB')
        self.assertIn('跨市场核对 250205.IB', resp.business_rows[0]['risk_flags_text'])

    def test_p1_12_prepare_payload_broker_mapping_and_invalid_direction(self) -> None:
        pipe = BondPipeline()
        self.addCleanup(pipe.close)
        for raw_fields in (
            {'message_direction': 'broker'},
            {'message_direction': '中介'},
            {'role': 'broker'},
            {'role': '中介'},
        ):
            _, norm_msg, _, _, _ = pipe._prepare_payload({'message': {'message_id': 'd1', 'raw_text': 'hi', **raw_fields}})
            self.assertEqual(norm_msg['message_direction'], 'received', raw_fields)

        _, _, _, norm_hist, _ = pipe._prepare_payload({
            'message': {'message_id': 'd2', 'raw_text': 'hi'},
            'history': [{'message_id': 'h1', 'raw_text': 'hi', 'message_direction': 'broker'}, {'message_id': 'h2', 'raw_text': 'hi', 'role': '中介'}],
        })
        self.assertEqual([h['message_direction'] for h in norm_hist], ['received', 'received'])

        # 未提供任何本方证据的消息不能冒认本方，明确本方身份仍归为发送。
        _, norm_default, _, _, _ = pipe._prepare_payload({'message': {'message_id': 'd3', 'raw_text': 'hi'}})
        self.assertEqual(norm_default['message_direction'], 'received')
        _, identified, _, _, _ = pipe._prepare_payload({
            'message': {'message_id': 'own-identity', 'raw_text': '收到', 'sender_org': '华夏理财'},
        })
        self.assertEqual(identified['message_direction'], 'sent')

        # 显式传入无法识别的方向/角色必须拒收（同时兼容 ValueError 与 BondParserError）
        for bad_payload in (
            {'message': {'message_id': 'b1', 'raw_text': 'hi', 'message_direction': 'weird'}},
            {'message': {'message_id': 'b2', 'raw_text': 'hi', 'role': 'mystery'}},
            {'message': {'message_id': 'b3', 'raw_text': 'hi'}, 'history': [{'message_id': 'h1', 'raw_text': 'hi', 'message_direction': 'weird'}]},
            {'message': {'message_id': 'b4', 'raw_text': 'hi'}, 'history': [{'message_id': 'h1', 'raw_text': 'hi', 'role': 'mystery'}]},
        ):
            with self.assertRaises((ValueError, BondParserError)) as ctx:
                pipe._prepare_payload(bad_payload)
            self.assertIsInstance(ctx.exception, ValueError)
            self.assertIsInstance(ctx.exception, BondParserError)


class TestP2Fixes(unittest.TestCase):
    def test_p2_1_agreement_no_newline_guard_paren_strip_and_colloquial_amend(self) -> None:
        for bad_agr in ('约定号：\nQT123456', '约定号：\nZ12345', '约定号：\n259936.SH', '约定号：\n12.17+0', '约定号： QT123456', '约定号： Z12345', '约定号： 259936.SH', '约定号： 12.17+0'):
            self.assertIsNone(_TICKET_AGREEMENT.search(bad_agr), bad_agr)

        conv = 'p21-agr'
        t1 = '【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏理财 约定号【613948】'
        s1 = process_spot_message(_msg('a1', t1, 'received', conv=conv, msg_time='2026-12-21T09:30:01+08:00'))['state']

        for paren_text in ('本方产品改为华夏合盈99号(约定号613948)', '本方产品改为华夏合盈99号（约定号613948）'):
            r_p = process_spot_message(_msg('a2', paren_text, 'sent', conv=conv, msg_time='2026-12-21T09:30:02+08:00'), s1)
            self.assertEqual(r_p['state']['deals'][0]['fields']['our_account_raw'], '华夏合盈99号', paren_text)

        for vol_text in ('约定号【613948】成交量改为1800万', '约定号613948 改为1800万'):
            r_v = process_spot_message(_msg('a3', vol_text, 'sent', conv=conv, msg_time='2026-12-21T09:30:03+08:00'), s1)
            self.assertNotIn('DEAL_AMEND_TARGET_CONFLICT', [x.get('code') for x in r_v['issues']], vol_text)
            self.assertEqual(r_v['state']['deals'][0]['fields']['volume_wan'], 1800.0, vol_text)

        # 不得把改价放行
        r_px = process_spot_message(_msg('a4', '约定号613948 改为2.45', 'sent', conv=conv, msg_time='2026-12-21T09:30:04+08:00'), s1)
        self.assertEqual(r_px['state']['deals'][0]['fields']['yield_pct'], 2.38)
        self.assertIn('DEAL_AMEND_TARGET_CONFLICT', [x.get('code') for x in r_px['issues']])

    def test_p2_2_separate_own_cp_allocations_commas_suffixes_and_stale_reconcile(self) -> None:
        conv = 'p22-alloc'
        receipt = (
            '1124+0 947801.SH 26岩霞08 1亿 净价98.637 远湾证券 to 华夏理财，约定号819\n'
            '本方产品分配：\n'
            '华夏合盈18号A 1,000万\n'
            '华夏合盈18号(专户) 9,000万\n'
            '对方产品分配：\n'
            '远湾安裕1号 4,000万\n'
            '远湾安裕2号 6,000万'
        )
        r1 = process_spot_message(_msg('al1', receipt, 'received', conv=conv, msg_time='2026-11-24T09:00:01+08:00', counterparty_institution='远湾证券'))
        self.assertNotIn('DEAL_ALLOCATION_VOLUME_CONFLICT', [x.get('code') for x in r1['issues']])
        f1 = r1['state']['deals'][0]['fields']
        self.assertEqual(f1['account_allocations'], [
            {'account': '华夏合盈18号A', 'volume_wan': 1000.0},
            {'account': '华夏合盈18号(专户)', 'volume_wan': 9000.0},
        ])
        self.assertEqual(f1['counterparty_account_allocations'], [
            {'account': '远湾安裕1号', 'volume_wan': 4000.0},
            {'account': '远湾安裕2号', 'volume_wan': 6000.0},
        ])

        # 多户对方分配不允许单户覆盖
        r_blk = process_spot_message(_msg('al2', '对方产品改为远湾安裕9号', 'sent', conv=conv, msg_time='2026-11-24T09:00:02+08:00', counterparty_institution='远湾证券'), r1['state'])
        self.assertIn('DEAL_AMEND_TARGET_CONFLICT', [x.get('code') for x in r_blk['issues']])

        # 改量后清理过期多户分配
        r_vol = process_spot_message(_msg('al3', '量改为8000万', 'sent', conv=conv, msg_time='2026-11-24T09:00:03+08:00', counterparty_institution='远湾证券'), r1['state'])
        f_vol = r_vol['state']['deals'][0]['fields']
        self.assertEqual(f_vol['volume_wan'], 8000.0)
        self.assertFalse(f_vol.get('account_allocations'))
        self.assertFalse(f_vol.get('counterparty_account_allocations'))

        # 单户对方分配在改户时同步更新
        single_cp = (
            '1124+0 947801.SH 26岩霞08 1亿 净价98.637 远湾证券 to 华夏理财，约定号820\n'
            '对方产品分配：\n'
            '远湾安裕1号 1亿'
        )
        rs1 = process_spot_message(_msg('as1', single_cp, 'received', conv='p22-single', msg_time='2026-11-24T09:00:01+08:00', counterparty_institution='远湾证券'))
        rs2 = process_spot_message(_msg('as2', '对方产品改为远湾安裕8号', 'sent', conv='p22-single', msg_time='2026-11-24T09:00:02+08:00', counterparty_institution='远湾证券'), rs1['state'])
        self.assertEqual(rs2['state']['deals'][0]['fields']['counterparty_account_raw'], '远湾安裕8号')
        self.assertEqual(rs2['state']['deals'][0]['fields']['counterparty_account_allocations'], [{'account': '远湾安裕8号', 'volume_wan': 10000.0}])

    def test_p2_3_bond_issue_number_not_net_price_and_transfer_product(self) -> None:
        self.assertIsNone(extract_price_form_token('25国开10 净价待定'))
        r = process_spot_message(_msg('np1', '25国开10 净价待定', 'sent', conv='p23-np'))
        for inq in r['state']['inquiries']:
            f = inq['fields']
            self.assertNotEqual(f.get('net_price'), 10.0)
            self.assertNotEqual(f.get('bond_name'), '25国开')

        deals, _ = parse_deal_tickets('【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏理财，产品：华夏合盈99号')
        self.assertEqual(len(deals), 1)
        self.assertEqual(deals[0].get('buyer_account_raw'), '华夏合盈99号')
        res_t = process_spot_message(_msg('tp1', '【国利】1) 259936.SH 25溪舟06 2.38 1600 12.21+0 桐舟银行 出给 华夏理财，产品：华夏合盈99号', 'received', conv='p23-tp'))
        self.assertEqual(res_t['deal_results'][0]['fields']['our_account_raw'], '华夏合盈99号')
        self.assertEqual(res_t['deal_results'][0]['fields']['counterparty_name'], '桐舟银行')

    def test_p2_4_bulk_bondless_instructions_preserve_side_code_and_yield_type(self) -> None:
        # 两只挂出盘口 -> 都要了 tkn / 都要了 行权
        q_txt = '250205.IB 25国开05 2.05 ofr 1000\n250210.IB 25国开10 2.15 ofr 2000'
        r0 = prepare_spot_context(_msg('b1', q_txt, 'received', conv='p24-tkn', msg_time='2026-12-21T09:30:01+08:00', llm_enabled=False))
        r_tkn = prepare_spot_context(_msg('b2', '都要了 tkn', 'sent', conv='p24-tkn', msg_time='2026-12-21T09:30:02+08:00', llm_enabled=False), state_json=r0['state_json'])
        res_tkn = loads_workflow_object(r_tkn['result_json'], 'result')
        self.assertEqual(len(res_tkn['current_results']), 2)
        for inq in res_tkn['current_results']:
            self.assertEqual(inq['fields'].get('side_code'), '3')

        r0_ex = prepare_spot_context(_msg('e1', q_txt, 'received', conv='p24-ex', msg_time='2026-12-21T09:30:01+08:00', llm_enabled=False))
        r_ex = prepare_spot_context(_msg('e2', '都要了 行权', 'sent', conv='p24-ex', msg_time='2026-12-21T09:30:02+08:00', llm_enabled=False), state_json=r0_ex['state_json'])
        res_ex = loads_workflow_object(r_ex['result_json'], 'result')
        self.assertEqual(len(res_ex['current_results']), 2)
        for inq in res_ex['current_results']:
            self.assertEqual(inq['fields'].get('yield_type'), 'EXERCISE')

    def test_p2_5_reference_candidates_preserve_aliases_and_full_name(self) -> None:
        rows = [
            {
                'bond_code': '250205.IB',
                'bond_name': '25国开05',
                'full_name': '国家开发银行2025年第五期金融债券',
                'aliases': ['国开2505', '开行05'],
            },
        ]
        idx = _build_master_data_index(rows)
        cands = _reference_candidates(idx)
        self.assertEqual(len(cands), 1)
        self.assertEqual(cands[0]['full_name'], '国家开发银行2025年第五期金融债券')
        self.assertEqual(cands[0]['aliases'], ['国开2505', '开行05'])


if __name__ == '__main__':
    unittest.main()
