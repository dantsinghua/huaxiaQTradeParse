"""Phase 1 (P0) & Phase 2 (P1/P2) 现券身份、方向判定、成交规则、Quebee 与工作流回归测试。

覆盖清单：
- DIR-P0-1: 机构层级分级、脱敏开关、卖给/买自/tkn/gvn 成交单、买/卖层级优先于行首买入/卖出、对手无转移方向翻转
- DIR-P0-2: message_direction=None 一致性与非法方向拒绝
- DIR-P0-3: 本方交易员/机器人 UIN/姓名/机构/来自华夏理财机器人、群聊第三方不撮合、引用对话逐行极性、canonical_name
- DIR-P0-4: 无方向询价保留 our_direction=None 及后续「给你吧」无冲突、_detect_direction 全矩阵（含收排除词、裸卖）
- RULE-P1-1: 口头成交会话对手标记 counterparty_from_session 与简称/法定全称互包含（排除母行/子公司差异）
- RULE-P1-2: 改成交携带中介确认单推进 oral_done -> confirmed/broker_ticket 并核销询价量，防后续重复单二次吸收
- RULE-P1-3: 独立中介成交单（inquiry_id=None）支持引用回复与显式改成交，债券/价格/方向仍不可变
- RULE-P1-4: 拒绝提议方自应答 DEAL_INTENT，放行对方疑问式成交意向（「还要吗？」）的 B4 确认
- RULE-P1-5: 空字符串 source_raw_text 不向 Quebee origMsg 泄漏 OCR 归一化文本
- RULE-P2-1: 【国利】ofr 1.5Y ... 残余为空、strip_broker_decor 跨行剥离腿号
- Quebee P1-3: is_canonical 跳过冗余抽取器、双边 -b/-o 独立方向、不继承无关已结案券方向、否定/第三方 tkn/gvn 门闩
- V-03 & Sandbox: history 重放仅索引一次 master_data_json；build_015 内联 huaxia/identity.py 并通过沙箱校验
"""
from __future__ import annotations

import copy
import json
import unittest
from unittest import mock

from huaxia.bond_parser.extractors import extract_quebee_side
from huaxia.bond_parser.pipeline import BondPipeline
from huaxia.bond_parser.quebee import (
    _resolve_our_direction_for_quote,
    build_quebee_mq_messages,
    enrich_spot_result_with_quebee_fields,
)
from huaxia.identity import normalize_identity_profile
from huaxia.spot_bond_context import (
    _detect_direction,
    process_spot_message,
    validate_spot_message,
)
from huaxia.spot_bond_parser import (
    _is_our_institution_name,
    _our_institution_tier,
    parse_deal_tickets,
    parse_market_quotes,
    strip_broker_decor,
)
from huaxia.spot_bond_workflow import (
    _effective_workflow_direction,
    prepare_spot_context,
)
from scripts.build_spot_bond_workflow import build_015, verify_spot_context_sandbox


def _msg(
    mid: str,
    text: str,
    direction: str | None = 'sent',
    *,
    conv: str = 'p0p1-conv',
    minute: int = 0,
    **extra,
) -> dict:
    m = {
        'message_id': mid,
        'conversation_id': conv,
        'message_direction': direction,
        'message_time': f'2026-12-19T10:{minute:02d}:00+08:00',
        'raw_text': text,
        'sender_id': 'our' if direction == 'sent' else 'peer',
    }
    m.update(extra)
    return m


class DirP01InstitutionAndDealTicketsTests(unittest.TestCase):
    def test_institution_tiers_default_and_production_masks(self) -> None:
        prof_default = normalize_identity_profile({'enable_test_mask_aliases': True})
        prof_prod = normalize_identity_profile({'enable_test_mask_aliases': False})

        for name in ('华夏理财', '华夏合盈46号', '华理'):
            self.assertEqual(_our_institution_tier(name, profile=prof_default), 2, name)
            self.assertEqual(_our_institution_tier(name, profile=prof_prod), 2, name)
            self.assertTrue(_is_our_institution_name(name, profile=prof_prod), name)

        self.assertEqual(_our_institution_tier('中诚信托汇鑫69号', profile=prof_default), 1)
        self.assertEqual(_our_institution_tier('中诚信托汇鑫69号', profile=prof_prod), 1)

        externals = (
            '中信信托', '华润信托', '中诚', '东兴', '诺德', '西藏',
            '华夏', '华夏银行', '华夏基金', '华夏久盈', '华夏人寿',
            '招商理财', '广银理财', '国寿资产',
        )
        for name in externals:
            self.assertEqual(_our_institution_tier(name, profile=prof_default), 0, name)
            self.assertEqual(_our_institution_tier(name, profile=prof_prod), 0, name)
            self.assertFalse(_is_our_institution_name(name, profile=prof_default), name)

        for mask in ('中国理财', '中国', 'XX理财', '【】'):
            self.assertEqual(_our_institution_tier(mask, profile=prof_default), 2, mask)
            self.assertEqual(_our_institution_tier(mask, profile=prof_prod), 0, mask)
            self.assertFalse(_is_our_institution_name(mask, profile=prof_prod), mask)

    def test_party_tiers_override_leading_buy_sell_and_support_maigei_maizi_tkn_gvn(self) -> None:
        # 显式买卖方层级优先于行首买入/卖出
        deals, _ = parse_deal_tickets(
            '【国利】1) 卖出 5Y 250205 25国开05 1.85 3000 12.19+0 中信证券 出给 华夏理财',
            message_direction='received',
        )
        self.assertEqual(len(deals), 1)
        self.assertEqual(deals[0]['our_direction'], 'bid')
        self.assertEqual(deals[0]['counterparty_name'], '中信证券')

        # 卖给 / 买自
        deals_mg, _ = parse_deal_tickets(
            '【平安】1) 买入 5Y 250205 25国开05 1.85 3000 12.19+0 华夏理财 卖给 招银理财',
            message_direction='received',
        )
        self.assertEqual(len(deals_mg), 1)
        self.assertEqual(deals_mg[0]['our_direction'], 'ofr')
        self.assertEqual(deals_mg[0]['counterparty_name'], '招银理财')

        deals_mz, _ = parse_deal_tickets(
            '【平安】1) 5Y 250205 25国开05 1.85 3000 12.19+0 华夏理财 买自 兴银理财',
            message_direction='received',
        )
        self.assertEqual(len(deals_mz), 1)
        self.assertEqual(deals_mz[0]['our_direction'], 'bid')
        self.assertEqual(deals_mz[0]['counterparty_name'], '兴银理财')

        # 经纪商 tkn / gvn 成交行
        d_tkn1, _ = parse_deal_tickets('华夏理财 tkn 中信 250205 1.85 3000', message_direction='received')
        self.assertEqual(len(d_tkn1), 1)
        self.assertEqual(d_tkn1[0]['our_direction'], 'bid')
        self.assertEqual(d_tkn1[0]['counterparty_name'], '中信')
        self.assertEqual(d_tkn1[0]['yield_pct'], 1.85)
        self.assertEqual(d_tkn1[0]['volume_wan'], 3000.0)

        d_tkn2, _ = parse_deal_tickets('中信 tkn 华夏理财 250205 1.85 3000', message_direction='received')
        self.assertEqual(len(d_tkn2), 1)
        self.assertEqual(d_tkn2[0]['our_direction'], 'ofr')
        self.assertEqual(d_tkn2[0]['counterparty_name'], '中信')

        d_gvn1, _ = parse_deal_tickets('华夏理财 gvn 中信 250205 1.85 3000', message_direction='received')
        self.assertEqual(len(d_gvn1), 1)
        self.assertEqual(d_gvn1[0]['our_direction'], 'ofr')
        self.assertEqual(d_gvn1[0]['counterparty_name'], '中信')

        d_gvn2, _ = parse_deal_tickets('中信 gvn 华夏理财 250205 1.85 3000', message_direction='received')
        self.assertEqual(len(d_gvn2), 1)
        self.assertEqual(d_gvn2[0]['our_direction'], 'bid')
        self.assertEqual(d_gvn2[0]['counterparty_name'], '中信')

    def test_leading_buy_sell_without_transfer_flips_on_received(self) -> None:
        line_buy = '【国利】1) 买入 5Y 250205 25国开05 1.85 3000 12.19+0'
        line_sell = '【国利】1) 卖出 5Y 250205 25国开05 1.85 3000 12.19+0'
        d_recv_buy, _ = parse_deal_tickets(line_buy, message_direction='received')
        d_recv_sell, _ = parse_deal_tickets(line_sell, message_direction='received')
        d_sent_buy, _ = parse_deal_tickets(line_buy, message_direction='sent')
        d_none_buy, _ = parse_deal_tickets(line_buy)
        self.assertEqual(d_recv_buy[0]['our_direction'], 'ofr')
        self.assertEqual(d_recv_sell[0]['our_direction'], 'bid')
        self.assertEqual(d_sent_buy[0]['our_direction'], 'bid')
        self.assertEqual(d_none_buy[0]['our_direction'], 'bid')


class DirP02AndP03DirectionIdentityGroupAndQuotedTests(unittest.TestCase):
    def test_dir_p0_2_message_direction_none_consistency_and_invalid_rejection(self) -> None:
        with self.assertRaises(ValueError):
            validate_spot_message(_msg('bad-1', 'hello', 'weird'))
        with self.assertRaises(ValueError):
            validate_spot_message(_msg('bad-2', 'hello', ''))

        # message_direction=None 时 _detect_direction、process_spot_message、workflow 三处一致视作 received
        self.assertEqual(_detect_direction('250205 2.05 bid 3000', None), ('ofr', 'bid'))
        m_none = _msg('n-1', '250205.IB 25国开05 2.05 bid 3000', None, conv='dir-none')
        self.assertEqual(_effective_workflow_direction(m_none), 'received')
        out = process_spot_message(m_none)
        self.assertEqual(out['state']['sources']['n-1']['message_direction'], 'received')
        # 对手报 bid 2.05 3000 -> 行情 quote_side='bid'（无本方方向分裂）
        self.assertEqual(len(out['quote_results']), 1)
        self.assertEqual(out['quote_results'][0]['fields']['quote_side'], 'bid')

    def test_dir_p0_3_own_trader_bot_and_canonical_name(self) -> None:
        prof = {
            'canonical_name': '华夏理财定制',
            'org_aliases': ['华夏理财定制', '华夏理财'],
            'own_trader_uins': ['uin-colleague-01'],
            'own_bot_uins': ['uin-bot-99'],
            'own_bot_name_patterns': ['华夏理财机器人'],
        }
        # 同事 UIN 在群聊里即使外层标成 received 也必须识别为 sent
        m1 = _msg(
            'id-1',
            '250205.IB 25国开05 2.05 bid 3000',
            'received',
            conv='own-id',
            sender_id='uin-colleague-01',
            identity_profile=prof,
        )
        st = process_spot_message(m1)['state']
        self.assertEqual(st['inquiries'][0]['fields']['our_direction'], 'bid')
        self.assertEqual(st['inquiries'][0]['fields']['yield_pct'], 2.05)

        m2 = _msg('id-2', 'done', 'received', conv='own-id', minute=1, sender_id='ext-1', counterparty_name='兴银理财')
        out2 = process_spot_message(m2, st)
        self.assertEqual(len(out2['deal_results']), 1)
        self.assertEqual(out2['deal_results'][0]['fields']['buyer_raw'], '华夏理财定制')

        # 文本以「来自华夏理财机器人」开头且外层标为 received -> 视为 sent
        m_bot = _msg(
            'bot-1',
            '来自华夏理财机器人 250205.IB 25国开05 2.08 bid 2000',
            'received',
            conv='own-bot',
            sender_id='unknown-bot',
        )
        out_bot = process_spot_message(m_bot)
        self.assertEqual(out_bot['state']['inquiries'][0]['fields']['our_direction'], 'bid')
        self.assertEqual(out_bot['state']['inquiries'][0]['fields']['yield_pct'], 2.08)

    def test_dir_p0_3_group_chat_blocks_third_party_cross_match(self) -> None:
        # 群聊中两个不同外部人 ext_A / ext_B 之间交互，无我方参与也未点名本方机构 -> 不撮合为我方成交
        m1 = _msg(
            'g-1', '250205.IB 25国开05 2.05 3000 给你', 'received',
            conv='grp-1', conversation_type='group', sender_id='ext_A',
        )
        st = process_spot_message(m1)['state']
        self.assertEqual(st['inquiries'][0]['counterparty_sender_id'], 'ext_A')

        for idx, reply_txt in enumerate(('done', 'tkn', '好', '2.05 3000 done'), start=2):
            m_ext_b = _msg(
                f'g-{idx}', reply_txt, 'received',
                conv='grp-1', minute=idx, conversation_type='group', sender_id='ext_B',
            )
            out_b = process_spot_message(m_ext_b, copy.deepcopy(st))
            self.assertEqual(out_b['deal_results'], [], reply_txt)
            self.assertNotEqual(out_b['state']['inquiries'][0]['status'], 'matched', reply_txt)
            reasons = set(out_b['message_analysis'].get('gate_reasons') or [])
            self.assertTrue(reasons & {'GROUP_THIRD_PARTY', 'ACK_NO_CONTEXT'}, (reply_txt, reasons))

        # 我方参与后，外部人 ext_A 成交应正常生效并记录 counterparty_sender_id
        m_our = _msg(
            'g-our-1', '250205.IB 25国开05 2.05 bid 3000', 'sent',
            conv='grp-2', conversation_type='group', sender_id='our_1',
        )
        st2 = process_spot_message(m_our)['state']
        m_ext_done = _msg(
            'g-our-2', 'done', 'received',
            conv='grp-2', minute=1, conversation_type='group', sender_id='ext_A',
        )
        out_ok = process_spot_message(m_ext_done, st2)
        self.assertEqual(len(out_ok['deal_results']), 1)
        self.assertEqual(out_ok['deal_results'][0]['fields']['our_direction'], 'bid')

    def test_dir_p0_3_quoted_dialog_preserves_per_line_polarity(self) -> None:
        raw = '(1)本方: 250205.IB 25国开05 bid 2.05 2000\n(2)对方: done'
        out = process_spot_message(_msg('q-1', raw, 'received', conv='quoted-1'))
        self.assertEqual(len(out['state']['inquiries']), 1)
        self.assertEqual(out['state']['inquiries'][0]['fields']['our_direction'], 'bid')
        self.assertEqual(out['state']['inquiries'][0]['fields']['yield_pct'], 2.05)
        self.assertEqual(len(out['deal_results']), 1)
        self.assertEqual(out['deal_results'][0]['fields']['our_direction'], 'bid')


class DirP04DirectionlessInquiryAndDetectDirectionTests(unittest.TestCase):
    def test_default_bid_can_be_replaced_by_explicit_offer_without_conflict(self) -> None:
        m1 = _msg('dl-1', '250205.IB 25国开05 2.05 3000', 'sent', conv='dirless-1')
        out1 = process_spot_message(m1)
        inq1 = out1['state']['inquiries'][0]
        self.assertEqual(inq1['fields']['our_direction'], 'bid')
        self.assertEqual(inq1['fields'].get('our_direction_source'), 'default_bid')

        m2 = _msg('dl-2', '给你吧', 'sent', conv='dirless-1', minute=1)
        out2 = process_spot_message(m2, out1['state'])
        codes = [it.get('code') for it in out2['issues']]
        self.assertNotIn('OUR_DIRECTION_CONFLICT', codes)
        inq2 = out2['state']['inquiries'][0]
        self.assertEqual(inq2['fields']['our_direction'], 'ofr')

    def test_detect_direction_full_matrix(self) -> None:
        # sent 问买/收/bid -> ofr (我方想卖)
        for txt in ('2.26收吗?', '2.26买吗?', '有bid吗?', '你收2000吗?'):
            self.assertEqual(_detect_direction(txt, 'sent')[0], 'ofr', txt)

        # received 问出/卖/ofr -> ofr (对手想买，我方卖)
        for txt in ('2.26出吗?', '还能出吗?', '有ofr吗?', '你卖吗?'):
            self.assertEqual(_detect_direction(txt, 'received')[0], 'ofr', txt)
        # 陈述句 "505 有ofr" 仍为对手出 -> 我方 bid
        self.assertEqual(_detect_direction('505 有ofr', 'received')[0], 'bid')

        # received 经纪商代报本方方向
        for txt, expect in (
            ('你们bid 2.27', 'bid'),
            ('您bid 2.27', 'bid'),
            ('华夏理财 bid 2.27', 'bid'),
            ('你们ofr 2.27', 'ofr'),
            ('华夏理财 ofr 2.27', 'ofr'),
            ('华夏理财 tkn 中信', 'bid'),
            ('华夏理财 gvn 中信', 'ofr'),
            # 外部同名机构华夏银行不误认本方
            ('华夏银行 bid 2.27', 'ofr'),
        ):
            self.assertEqual(_detect_direction(txt, 'received')[0], expect, txt)

        # 裸「收」排除词不误判 bid
        for non_bid in ('收到', '收益率2.10', '收益不错', '收盘了', '回收', '拒收', '代收', '应收'):
            self.assertIsNone(_detect_direction(non_bid, 'sent')[0], non_bid)

        # 裸「卖」及「出吧/出了/能出」识别 ofr；否定不触发
        for sell_txt in ('卖3000', '我卖', '想卖', '出吧', '出了', '能出'):
            self.assertEqual(_detect_direction(sell_txt, 'sent')[0], 'ofr', sell_txt)
        for neg_txt in ('不卖', '没卖', '不能出', '不出了', '卖不了'):
            self.assertIsNone(_detect_direction(neg_txt, 'sent')[0], neg_txt)


class Phase2SpotRulesTests(unittest.TestCase):
    def test_rule_p1_1_session_cp_flag_and_substring_containment(self) -> None:
        # 1) 口头成交从会话 counterparty_name 兜底时打上 counterparty_from_session=True，后续中介成交单写明对手能吸收
        m1 = _msg('p11-1', '250205.IB 25国开05 1.85 bid 2000', 'sent', conv='p11-a', counterparty_name='老王经纪')
        st = process_spot_message(m1)['state']
        m2 = _msg('p11-2', 'done', 'received', conv='p11-a', minute=1, counterparty_name='老王经纪')
        out2 = process_spot_message(m2, st)
        self.assertTrue(out2['deal_results'][0]['fields'].get('counterparty_from_session'))

        tk = '【国利】1) 5Y 250205.IB 25国开05 1.85 2000 12.19+0 兴银理财 出给 华夏理财'
        m3 = _msg('p11-3', tk, 'received', conv='p11-a', minute=2, counterparty_name='老王经纪')
        out3 = process_spot_message(m3, out2['state'])
        self.assertEqual(len(out3['state']['deals']), 1)
        self.assertEqual(out3['state']['deals'][0]['fields']['counterparty_name'], '兴银理财')
        self.assertFalse(out3['state']['deals'][0]['fields'].get('counterparty_from_session'))

        # 2) 简称与法定全称互包含吸收：兴银理财 ↔ 兴银理财有限责任公司
        dc = '（二次成交确认）债券代码:250205.IB 债券名称:25国开05 金额:2000 价格:1.85 交易方向:bid DONE 交易对手:兴银理财 清算速度:12.19+0'
        tk_full = '【国利】1) 5Y 250205.IB 25国开05 1.85 2000 12.19+0 兴银理财有限责任公司 出给 华夏理财'
        st_sub = process_spot_message(_msg('p11-b1', dc, 'received', conv='p11-b'))['state']
        out_sub = process_spot_message(_msg('p11-b2', tk_full, 'received', conv='p11-b', minute=1), st_sub)
        self.assertEqual(len(out_sub['state']['deals']), 1)
        self.assertEqual(out_sub['state']['deals'][0]['confirmation_stage'], 'broker_ticket')

    def test_rule_p1_2_amended_broker_ticket_promotes_stage_and_counts_fill_once(self) -> None:
        m1 = _msg('p12-1', '250205.IB 25国开05 1.85 bid 3000', 'sent', conv='p12')
        st = process_spot_message(m1)['state']
        m2 = _msg('p12-2', 'done 2000', 'received', conv='p12', minute=1)
        st = process_spot_message(m2, st)['state']
        born_id = st['deals'][0]['deal_id']
        self.assertEqual(st['deals'][0]['confirmation_stage'], 'oral_done')
        self.assertEqual(st['deals'][0]['status'], 'matched')

        # 引用原成交发更正中介成交单（量 2000 -> 3000）
        tk_amend = '【国利】1) 5Y 250205.IB 25国开05 1.85 3000 12.19+0 兴银理财 出给 华夏理财'
        m3 = _msg('p12-3', tk_amend, 'received', conv='p12', minute=2, reply_to_message_id='p12-2')
        out3 = process_spot_message(m3, st)
        self.assertEqual(len(out3['state']['deals']), 1)
        d3 = out3['state']['deals'][0]
        self.assertEqual(d3['deal_id'], born_id)
        self.assertEqual(d3['fields']['volume_wan'], 3000.0)
        self.assertEqual(d3['status'], 'confirmed')
        self.assertEqual(d3['confirmation_stage'], 'broker_ticket')
        self.assertIn('broker_ticket', [c['stage'] for c in d3['confirmation_chain']])
        self.assertEqual(out3['state']['inquiries'][0]['fields']['filled_volume_wan'], 3000.0)
        self.assertEqual(out3['state']['inquiries'][0]['status'], 'filled')

        # 相同回执再次到达仍是同一笔，不得再核销询价。
        m4 = _msg('p12-4', tk_amend, 'received', conv='p12', minute=3)
        out4 = process_spot_message(m4, out3['state'])
        self.assertEqual(len(out4['state']['deals']), 1)
        self.assertEqual(out4['state']['deals'], [d3])
        self.assertEqual(out4['state']['inquiries'][0]['fields']['filled_volume_wan'], 3000.0)
        self.assertEqual(out4['state']['inquiries'][0]['status'], 'filled')
        self.assertFalse(out4['deal_results'])

    def test_rule_p1_3_standalone_broker_deal_amend_and_immutability(self) -> None:
        tk = '【国利】1) 5Y 250205 25国开05 1.85 2000 12.19+0 兴银理财 出给 华夏理财'
        st0 = process_spot_message(_msg('p13-1', tk, 'received', conv='p13'))['state']
        self.assertEqual(len(st0['deals']), 1)
        self.assertIsNone(st0['deals'][0].get('inquiry_id'))
        born_id = st0['deals'][0]['deal_id']

        # 1) 引用回复改量、改清算、改行权
        o_vol = process_spot_message(_msg('p13-2', '量改为3000', 'sent', conv='p13', minute=1, reply_to_message_id='p13-1'), st0)
        self.assertEqual(o_vol['state']['deals'][0]['deal_id'], born_id)
        self.assertEqual(o_vol['state']['deals'][0]['fields']['volume_wan'], 3000.0)

        o_set = process_spot_message(_msg('p13-3', '12.21+0', 'sent', conv='p13', minute=2, reply_to_message_id='p13-1'), o_vol['state'])
        self.assertEqual(o_set['state']['deals'][0]['fields']['settlement_raw'], '12.21+0')

        o_ex = process_spot_message(_msg('p13-4', '行权', 'sent', conv='p13', minute=3, reply_to_message_id='p13-1'), o_set['state'])
        self.assertEqual(o_ex['state']['deals'][0]['fields']['exercise_flag'], '行权')

        # 2) 不带引用但显式改成交话语
        o_exp = process_spot_message(_msg('p13-5', '量改为2500', 'sent', conv='p13', minute=4), o_ex['state'])
        self.assertEqual(o_exp['state']['deals'][0]['fields']['volume_wan'], 2500.0)
        self.assertEqual(len(o_exp['state']['deals']), 1)

        # 3) 无引用试图改价格、或引用改方向 -> 拒绝（DEAL_LOCKED），原价/方向/债券不动；明确引用原成交单改价 -> 放行
        o_px_no_ref = process_spot_message(_msg('p13-6a', '价格改为1.90', 'sent', conv='p13', minute=5), o_exp['state'])
        self.assertIn('DEAL_LOCKED', o_px_no_ref['message_analysis']['gate_reasons'])
        self.assertEqual(o_px_no_ref['state']['deals'][0]['fields']['yield_pct'], 1.85)

        o_dir = process_spot_message(_msg('p13-7', '改为ofr', 'sent', conv='p13', minute=6, reply_to_message_id='p13-1'), o_px_no_ref['state'])
        self.assertIn('DEAL_LOCKED', o_dir['message_analysis']['gate_reasons'])
        self.assertEqual(o_dir['state']['deals'][0]['fields']['our_direction'], 'bid')

        o_px_ref = process_spot_message(_msg('p13-8', '价格改为1.90', 'sent', conv='p13', minute=7, reply_to_message_id='p13-1'), o_dir['state'])
        self.assertEqual(o_px_ref['state']['deals'][0]['fields']['yield_pct'], 1.90)

    def test_rule_p1_4_reject_self_ack_and_allow_opposite_question_intent_ack(self) -> None:
        # 1) 拒绝提议方自应答
        st_s = process_spot_message(_msg('sa-1', '250205.IB 25国开05 2.05 bid 3000', 'sent', conv='p14-self'))['state']
        st_s = process_spot_message(_msg('sa-2', '2.06 3000', 'received', conv='p14-self', minute=1), st_s)['state']
        st_s = process_spot_message(_msg('sa-3', '点不点？', 'sent', conv='p14-self', minute=2), st_s)['state']
        out_self = process_spot_message(_msg('sa-4', '好', 'sent', conv='p14-self', minute=3), st_s)
        self.assertNotEqual(out_self['state']['inquiries'][0]['status'], 'matched')
        self.assertNotIn('MATCH_CONFIRM', out_self['message_intents'])

        # 2) 对手疑问式成交意向（被 QUESTION 门控未改 last_proposer），我方应答「好」应通过 B4 确认成交
        st_q = process_spot_message(_msg('qa-1', '250205.IB 25国开05 2.05 bid 3000', 'sent', conv='p14-q'))['state']
        st_q = process_spot_message(_msg('qa-2', '还要吗？', 'received', conv='p14-q', minute=1), st_q)['state']
        out_q = process_spot_message(_msg('qa-3', '好', 'sent', conv='p14-q', minute=2), st_q)
        inq_q = out_q['state']['inquiries'][0]
        self.assertEqual(inq_q['status'], 'matched')
        self.assertEqual(inq_q['fields']['yield_pct'], 2.05)
        self.assertEqual(inq_q['fields']['counter_yield_pct'], 2.05)
        self.assertIn('MATCH_CONFIRM', out_q['message_intents'])

    def test_rule_p1_5_empty_source_raw_text_never_leaks_ocr_into_orig_msg(self) -> None:
        # 直接测 quebee.py 空字符串 source_raw_text
        st = process_spot_message(_msg('im-0', '250205.IB 25国开05 2.01 bid 3000', 'sent', conv='p15'))['state']
        img_msg = _msg(
            'im-1',
            '5Y 250205.IB 25国开05 2.01 ofr 3000 国利',
            'received',
            conv='p15',
            minute=1,
            source_raw_text='',
        )
        res = process_spot_message(img_msg, st)
        enr = enrich_spot_result_with_quebee_fields(res, message=img_msg)
        mqs = build_quebee_mq_messages(enr, message=img_msg, session_id='p15')
        quote_mqs = [m for m in mqs if m['route'] == 'batch_quote']
        self.assertTrue(quote_mqs)
        for m in quote_mqs:
            self.assertEqual(m['payload']['origMsg'], '')

        # 再测 pipeline.py：纯图片 raw_text='' 注入 OCR 后 source_raw_text 保持 ''，origMsg 为 ''
        class _FakeDslExec:
            def execute_spot_bond(self, msg, state, history):
                return copy.deepcopy(fake_raw), 'test-dsl'

        pipe = BondPipeline(dsl_executor=_FakeDslExec())
        fake_raw = copy.deepcopy(res)
        fake_raw['message_analysis'] = {**fake_raw.get('message_analysis', {}), 'ocr_text_normalized': '5Y 250205.IB 25国开05 2.01 ofr 3000 国利'}
        pure_img_msg = _msg('im-2', '', 'received', conv='p15', minute=2, content_type='image')
        out_pipe = pipe.parse({'message': pure_img_msg, 'state': st, 'history': []})
        quote_mqs2 = [m for m in out_pipe.mq_messages if m['route'] == 'batch_quote']
        self.assertTrue(quote_mqs2)
        for m in quote_mqs2:
            self.assertEqual(m['payload']['origMsg'], '')

    def test_rule_p2_1_broker_decor_before_head_and_multiline_leg_strip(self) -> None:
        qs, tail = parse_market_quotes('【国利】ofr 1.5Y 250201 25国开01 2.01 1000')
        self.assertEqual(len(qs), 1)
        self.assertEqual(qs[0]['quote_side'], 'ofr')
        self.assertEqual(tail.strip(), '')

        stripped = strip_broker_decor('【国利】\n1) 25国开01 2.01 1000 bid', drop_leg_no=True)
        self.assertEqual(stripped.strip(), '25国开01 2.01 1000 bid')


class QuebeeP13AndWorkflowV03Tests(unittest.TestCase):
    def test_quebee_p1_3_canonical_skips_redundant_extractors(self) -> None:
        m = _msg('qb-1', '250205.IB 25国开05 2.05 bid 3000', 'sent', conv='qb-canon')
        res = process_spot_message(m)
        res['quebee_fields_canonical'] = True
        for lst_k in ('current_results', 'final_results'):
            for item in res.get(lst_k) or []:
                item['fields'].update({'price_type': '3', 'side_code': '1', 'our_price_str': '2.05', 'security_type': '2'})
        for item in res['state'].get('inquiries') or []:
            item['fields'].update({'price_type': '3', 'side_code': '1', 'our_price_str': '2.05', 'security_type': '2'})

        with mock.patch('huaxia.bond_parser.quebee.extract_oco_flag') as m_oco, \
             mock.patch('huaxia.bond_parser.quebee.extract_private_quote_flag') as m_priv, \
             mock.patch('huaxia.bond_parser.quebee.extract_trade_conditions') as m_cond, \
             mock.patch('huaxia.bond_parser.quebee.extract_broker_comp_id') as m_brk, \
             mock.patch('huaxia.bond_parser.quebee.extract_quebee_side') as m_side:
            enrich_spot_result_with_quebee_fields(res, message=m)
            self.assertEqual(m_oco.call_count, 0)
            self.assertEqual(m_priv.call_count, 0)
            self.assertEqual(m_cond.call_count, 0)
            self.assertEqual(m_brk.call_count, 0)
            self.assertEqual(m_side.call_count, 0)

    def test_quebee_p1_3_bilateral_legs_preserve_bond_our_direction(self) -> None:
        # Quebee quote_new 协议口径：-b/-o 拆腿表达双边盘口价格，data['side'] 统一为该券本方方向（bid='1', ofr='2'）
        st = process_spot_message(_msg('bi-0', '250205.IB 25国开05 2.05 bid 3000', 'sent', conv='qb-bi'))['state']
        m_bi = _msg('bi-1', '5Y 250205.IB 25国开05 2.06/2.04 2000/3000 国利', 'received', conv='qb-bi', minute=1)
        res = process_spot_message(m_bi, st)
        enr = enrich_spot_result_with_quebee_fields(res, message=m_bi)
        mqs = [m for m in build_quebee_mq_messages(enr, message=m_bi, session_id='qb-bi') if m['route'] == 'batch_quote']
        by_qid = {m['payload']['data']['quoteID']: m['payload']['data']['side'] for m in mqs}
        b_legs = [v for k, v in by_qid.items() if k.endswith('-b')]
        o_legs = [v for k, v in by_qid.items() if k.endswith('-o')]
        self.assertEqual(b_legs, ['1'])
        self.assertEqual(o_legs, ['1'])

    def test_quebee_p1_3_no_unrelated_filled_bond_direction_fallback(self) -> None:
        state = {
            'inquiries': [
                {
                    'inquiry_id': 'si-old',
                    'status': 'filled',
                    'fields': {'bond_code': '240001.IB', 'bond_name': '24国债01', 'our_direction': 'bid'},
                }
            ],
            'fuzzy_inquiries': [],
        }
        # 无关新券不能继承已结案旧券的 bid 方向
        od_other = _resolve_our_direction_for_quote(
            {'bond_code': '250205.IB', 'bond_name': '25国开05'},
            {},
            state=state,
            message={},
        )
        self.assertEqual(od_other, '')
        # 同券已结案历史仍保留
        od_same = _resolve_our_direction_for_quote(
            {'bond_code': '240001.IB', 'bond_name': '24国债01'},
            {},
            state=state,
            message={},
        )
        self.assertEqual(od_same, 'bid')

    def test_quebee_p1_3_extract_quebee_side_guards_negation_and_third_party(self) -> None:
        for txt in ('不点', '没点', '别点', '不tkn', '点不了', '有人tkn了', '市场tkn了', '别人点走了'):
            self.assertEqual(extract_quebee_side('bid', txt, message_direction='sent'), '1', txt)
        for txt in ('不gvn', '没给价', '别给价', '有人gvn了', '不给你了'):
            self.assertEqual(extract_quebee_side('ofr', txt, message_direction='sent'), '2', txt)
        self.assertEqual(extract_quebee_side('bid', 'tkn 2000', message_direction='sent'), '3')
        self.assertEqual(extract_quebee_side('ofr', 'gvn 2000', message_direction='sent'), '4')

    def test_v03_master_data_indexed_once_across_history_replay(self) -> None:
        master = json.dumps([
            {'entity_type': 'bond', 'bond_code': '250205.IB', 'bond_name': '25国开05', 'market': 'IB', 'active': True, 'reviewed': True},
        ], ensure_ascii=False)
        hist = [
            _msg('h-1', '25国开05 2.05 bid 3000', 'sent', conv='v03-c', minute=0),
            _msg('h-2', '2.06 3000', 'received', conv='v03-c', minute=1),
            _msg('h-3', '2.055 bid', 'sent', conv='v03-c', minute=2),
        ]
        cur = _msg('h-4', '2.055 3000', 'received', conv='v03-c', minute=3)
        import huaxia.spot_bond_workflow as sbw
        with mock.patch.object(sbw, '_build_master_data_index', wraps=sbw._build_master_data_index) as m_idx:
            out = prepare_spot_context(
                json.dumps(cur, ensure_ascii=False),
                '{}',
                json.dumps(hist, ensure_ascii=False),
                False,
                master,
            )
            self.assertEqual(m_idx.call_count, 1)
        state = json.loads(out['state_json'])
        self.assertEqual(state['inquiries'][0]['fields']['bond_code'], '250205')

    def test_build_015_inlines_identity_and_passes_dify_sandbox_check(self) -> None:
        doc = build_015()
        verify_spot_context_sandbox(doc)
        engine_nodes = [
            n['data']['code']
            for n in doc['workflow']['graph']['nodes']
            if n['id'] in ('pre', 'preimg', 'textmerge', 'imagemerge')
        ]
        self.assertEqual(len(engine_nodes), 4)
        for code in engine_nodes:
            self.assertIn('def classify_institution_tier', code)
        for pid in ('textprompt', 'imageprompt'):
            pcode = next(n['data']['code'] for n in doc['workflow']['graph']['nodes'] if n['id'] == pid)
            self.assertLess(len(pcode.encode('utf-8')), 250_000, f'{pid} should remain slim')


if __name__ == '__main__':
    unittest.main()
