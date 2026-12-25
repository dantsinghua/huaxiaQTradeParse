"""现券核心引擎 Code Review P0（6项）、P1（5项）及 P2 沙箱守卫专项回归测试。

覆盖范围：
- P0-D1 + P1-D4: S6 回退门闩（禁止 product_conflicts 劫持、排除 source_withdrawn、按 last_vol_proposer/last_proposer 取最终达成量、无券码回单纠偏 bond_name 并迁移 bond_anchors.last_inquiry_id）
- P0-D2: business_date 跨日隔离缺时间死锁解除、_inquiry_on_message_day/_deal_on_message_day 无时间回退、_additional_execution 与成交后重开补写 business_date
- P0-D3 + P1-D2: 机构分组报价邮储大行、非银/政金债排除、估值优先去重锚点、finditer 空格与英文侧、无表头默认翻向迁量、双边单侧更新保 bilateral、同句冲突原子拒绝、股份要30/带价带量
- P0-D4: BROKER_DECOR_RE 仅在独立行首/行尾剥离裸中介名，严禁误擦回单买卖方与「平安475出」
- P0-D5: 时间戳行情预处理分离、单斜杠尾量禁收裸小数/侧词前 token、时间戳优先于 price_plan 及 2.4/ofr* --/3000* ... 13:16:07 ofr 落位
- P0-D6: BOND_YEAR_PAT 覆盖 yy+2 且下界兼容 09/10 老国债、消除 enrichment 硬编码 2[0-6]、拦截 2位数字+动作词+中文大写金额/补语口语短语且保留 25进出口/26出海01
- P1-D1 + P1-D5: display_projection 空 state 回退、book_before_tail 拆分、脏 *_type 清理与 own_price_type 对齐、business_view 透传 book_before_tail、business_sheets 禁产空幽灵行与 volume_lots 分档渲染
- P1-D3: _SETTLE_AMEND_RE 收紧不吞逗号、多字段引用改成交前置原子落账/拒绝
- P2-现券1: huaxia/spot_context/ 全部内联子模块具备 _DIFY_SANDBOX 导入守卫且零顶层 import os
"""
from __future__ import annotations

import ast
import copy
from datetime import date
import pathlib
import unittest

from huaxia.bond_parser.business_sheets import SpotBusinessSheetBuilder
from huaxia.bond_parser.business_view import build_bond_business_rows
from huaxia.bond_parser.display_projection import (
    bind_directed_counter_offers,
    project_spot_display_records,
)
from huaxia.spot_bond_context import process_spot_message
from huaxia.spot_bond_parser import (
    _bond_name_matches,
    _bond_year_pat,
    parse_deal_tickets,
    parse_market_quotes,
    strip_broker_decor,
)
from huaxia.spot_context import INLINE_MODULES as SPOT_CONTEXT_INLINE_MODULES
from huaxia.spot_context.constants import NEW_BOND_NAME_RE, _SETTLE_AMEND_RE
from huaxia.spot_context.inquiry_ops import _deal_fallback_inquiry_candidates
from huaxia.spot_context.state_helpers import _deal_on_message_day, _inquiry_on_message_day
from huaxia.spot_parser.market_quotes import _group_anchor, _group_targets
from huaxia.spot_workflow.enrichment import _SPOT_DIR_BOND_FALLBACK_RE


def _msg(
    mid: str,
    text: str,
    direction: str = 'received',
    *,
    conv: str = 'conv-cr',
    msg_time: str | None = '2026-12-25T10:00:00+08:00',
    reply_to: str | None = None,
    sender_id: str | None = None,
    cp_name: str | None = '外部机构',
    cp_inst: str | None = None,
) -> dict:
    m: dict = {
        'message_id': mid,
        'conversation_id': conv,
        'source_account_id': 'trader-huaxia',
        'conversation_type': 'single',
        'sender_id': sender_id or ('our-1' if direction == 'sent' else 'peer-1'),
        'message_direction': direction,
        'raw_text': text,
        'content_type': 'text',
        'source_text_complete': True,
        'counterparty_name': cp_name,
    }
    if msg_time is not None:
        m['message_time'] = msg_time
    if reply_to is not None:
        m['reply_to_message_id'] = reply_to
    if cp_inst is not None:
        m['counterparty_institution'] = cp_inst
    return m


def _run(conv: str, turns: list[tuple[str, str, dict]]) -> tuple[list[dict], dict]:
    state: dict = {}
    outs: list[dict] = []
    for idx, (direction, text, extra) in enumerate(turns, 1):
        kw = dict(extra)
        if 'msg_time' not in kw:
            kw['msg_time'] = f'2026-12-25T10:{idx:02d}:00+08:00'
        res = process_spot_message(_msg(f'{conv}-m{idx}', text, direction, conv=conv, **kw), state)
        state = res['state']
        outs.append(res)
    return outs, state


class TestP0D1AndP1D4S6FallbackAndAnchorMigration(unittest.TestCase):
    def test_s6_blocked_when_same_bond_has_product_conflict(self) -> None:
        # 1) 22中国信达债01 口头成交（放华夏合盈1号）；
        # 2) 另有一笔 21中国信达债01 matched 无券码询价（同价同量同向）；
        # 3) 来一张 22中国信达债01 正式回单但产品户冲突（华夏合盈99号）-> 触发 DEAL_PRODUCT_CONFLICT，
        #    严禁通过 S6 劫持无关的 21中国信达债01 matched 询价！
        t_prod2 = '【国利】1) 092280003.IB 22中国信达债01 1.85 5000 12.25+0 中邮人寿 出给 华夏合盈99号'
        outs, st = _run('s6-pc2', [
            ('sent', '092280003.IB 22中国信达债01 1.85 bid 5000 放华夏合盈1号', {}),
            ('received', 'done', {}),
            ('sent', '21中国信达债01 1.85 bid 5000', {}),
            ('received', '给你', {}),
            ('received', t_prod2, {}),
        ])
        last = outs[-1]
        codes = [x.get('code') for x in (last.get('issues') or [])]
        self.assertIn('DEAL_PRODUCT_CONFLICT', codes)
        inq_21 = next(i for i in st['inquiries'] if i['fields'].get('bond_name') == '21中国信达债01')
        self.assertEqual(inq_21['status'], 'matched')
        self.assertIsNone(inq_21.get('closed_deal_id'))
        self.assertEqual(inq_21['fields'].get('bond_name'), '21中国信达债01')
        # 新来的冲突回单不得绑定到 21中国信达债01 的询价
        for d in last.get('deal_results') or []:
            self.assertNotEqual(d.get('inquiry_id'), inq_21['inquiry_id'])

    def test_s6_skips_source_withdrawn_inquiry(self) -> None:
        state = {
            'business_date': '2026-12-25',
            'sources': {},
            'deals': [],
            'inquiries': [{
                'inquiry_id': 'si-1',
                'status': 'matched',
                'source_withdrawn': True,
                'business_date': '2026-12-25',
                'last_proposer': 'counter',
                'last_vol_proposer': 'counter',
                'fields': {
                    'bond_code': None,
                    'bond_name': '21中国信达债01',
                    'our_direction': 'bid',
                    'yield_pct': 1.85,
                    'volume_wan': 5000.0,
                    'filled_volume_wan': 0.0,
                },
            }],
        }
        deal_dict = {
            'bond_code': '092280003',
            'market': 'IB',
            'bond_name': '22中国信达债01',
            'our_direction': 'bid',
            'yield_pct': 1.85,
            'volume_wan': 5000.0,
        }
        cands = _deal_fallback_inquiry_candidates(
            state, deal_dict, '22中国信达债01', lambda s: (s or '').upper(),
            message=_msg('m-w', '', msg_time='2026-12-25T10:10:00+08:00'),
        )
        self.assertEqual(cands, [])

    def test_s6_uses_last_vol_proposer_agreed_volume(self) -> None:
        # 我方原报 5000，对手还 3000（last_vol_proposer='counter'），达成量应取 3000 而非旧的 5000
        state = {
            'business_date': '2026-12-25',
            'sources': {},
            'deals': [],
            'inquiries': [{
                'inquiry_id': 'si-vol',
                'status': 'matched',
                'business_date': '2026-12-25',
                'last_proposer': 'counter',
                'last_vol_proposer': 'counter',
                'fields': {
                    'bond_code': None,
                    'bond_name': '21中国信达债01',
                    'our_direction': 'bid',
                    'yield_pct': 1.85,
                    'counter_yield_pct': 1.85,
                    'volume_wan': 5000.0,
                    'counter_volume_wan': 3000.0,
                    'filled_volume_wan': 0.0,
                },
            }],
        }
        msg = _msg('m-v', '', msg_time='2026-12-25T10:10:00+08:00')
        deal_3k = {
            'bond_code': '092280003', 'market': 'IB', 'bond_name': '22中国信达债01',
            'our_direction': 'bid', 'yield_pct': 1.85, 'volume_wan': 3000.0,
        }
        deal_5k = dict(deal_3k, volume_wan=5000.0)
        self.assertEqual(len(_deal_fallback_inquiry_candidates(state, deal_3k, '22中国信达债01', lambda s: s or '', msg)), 1)
        self.assertEqual(_deal_fallback_inquiry_candidates(state, deal_5k, '22中国信达债01', lambda s: s or '', msg), [])

        # 端到端对话：我方报 5000 -> 对手还 3000 -> 我方「可以」 -> 3000 回单命中 S6
        ticket_3k = '【国利】1) 092280003.IB 22中国信达债01 1.85 3000 12.25+0 中邮人寿 出给 华夏理财'
        _, st = _run('s6-e2e-3k', [
            ('sent', '21中国信达债01 1.85 bid 5000', {}),
            ('received', '1.85 给3000', {}),
            ('sent', '可以', {}),
            ('received', ticket_3k, {}),
        ])
        self.assertEqual(len(st['deals']), 1)
        self.assertEqual(st['deals'][0]['inquiry_id'], st['inquiries'][0]['inquiry_id'])
        self.assertEqual(st['inquiries'][0]['fields']['bond_name'], '22中国信达债01')

    def test_s6_codeless_ticket_corrects_bond_name_and_migrates_anchor(self) -> None:
        codeless_ticket = '【国利】1) 22中国信达债01 1.85 5000 12.25+0 中邮人寿 出给 华夏理财'
        _, st = _run('s6-codeless', [
            ('sent', '21中国信达债01 1.85 bid 5000', {}),
            ('received', '给你', {}),
            ('received', codeless_ticket, {}),
        ])
        self.assertEqual(len(st['deals']), 1)
        inq = st['inquiries'][0]
        self.assertEqual(st['deals'][0]['inquiry_id'], inq['inquiry_id'])
        self.assertEqual(inq['fields']['bond_name'], '22中国信达债01')
        anchors = st['bond_anchors']
        old_anc = anchors.get('NAME:21中国信达债01')
        new_anc = anchors.get('NAME:22中国信达债01')
        self.assertIsNotNone(new_anc)
        self.assertEqual(new_anc.get('last_inquiry_id'), inq['inquiry_id'])
        if old_anc is not None:
            self.assertIsNone(old_anc.get('last_inquiry_id'))


class TestP0D2BusinessDateCrossDayIsolation(unittest.TestCase):
    def test_undated_first_message_then_dated_enables_cross_day_expiry(self) -> None:
        r1 = process_spot_message(_msg('d2-m1', '250205.IB 25国开05 2.05 bid 3000', 'sent', conv='c-d2', msg_time=None))
        st1 = r1['state']
        self.assertEqual(st1['business_date'], '1970-01-01')

        # 第 2 条消息带上真实日期 -> 解除 '1970-01-01' 死锁，同步更新 state['business_date'] 与 focus
        r2 = process_spot_message(
            _msg('d2-m2', '2.04可以吗', 'received', conv='c-d2', msg_time='2026-12-25T10:05:00+08:00'),
            st1,
        )
        st2 = r2['state']
        self.assertEqual(st2['business_date'], '2026-12-25')
        self.assertEqual(st2['inquiries'][0]['business_date'], '2026-12-25')

        # 次日消息到达 -> 昨日未结案询价必须正常过期隔离
        r3 = process_spot_message(
            _msg('d2-m3', '早上好', 'received', conv='c-d2', msg_time='2026-12-26T09:00:00+08:00'),
            st2,
        )
        st3 = r3['state']
        self.assertEqual(st3['business_date'], '2026-12-26')
        self.assertEqual(st3['inquiries'][0]['status'], 'expired')

    def test_undated_message_falls_back_to_state_business_date(self) -> None:
        st = {'business_date': '2026-12-25', 'sources': {}}
        inq_today = {'inquiry_id': 'si-1', 'business_date': '2026-12-25', 'status': 'inquiring'}
        inq_prev = {'inquiry_id': 'si-2', 'business_date': '2026-12-24', 'status': 'inquiring'}
        deal_today = {'deal_id': 'bd-1', 'trade_day': '2026-12-25'}
        deal_prev = {'deal_id': 'bd-2', 'trade_day': '2026-12-24'}
        undated_msg = _msg('u-1', '好的', msg_time=None)

        self.assertTrue(_inquiry_on_message_day(st, inq_today, undated_msg))
        self.assertFalse(_inquiry_on_message_day(st, inq_prev, undated_msg))
        self.assertTrue(_deal_on_message_day(st, deal_today, undated_msg))
        self.assertFalse(_deal_on_message_day(st, deal_prev, undated_msg))

        # 双方均无真实日期时放行
        st_undated = {'business_date': '1970-01-01', 'sources': {}}
        self.assertTrue(_inquiry_on_message_day(st_undated, inq_today, undated_msg))
        self.assertTrue(_deal_on_message_day(st_undated, deal_today, undated_msg))

    def test_additional_execution_and_post_deal_reopen_write_business_date(self) -> None:
        ticket = '【国利】1) 250205.IB 25国开05 2.05 3000 12.25+0 兴银理财 出给 华夏理财'
        # 1) 成交后再来一笔（_additional_execution）
        _, st_add = _run('c-add-bd', [
            ('received', ticket, {'msg_time': '2026-12-25T10:01:00+08:00'}),
            ('sent', '再成交2000', {'msg_time': None}),
        ])
        add_inqs = [i for i in st_add['inquiries'] if i.get('source_deal_id')]
        self.assertEqual(len(add_inqs), 1)
        self.assertEqual(add_inqs[0].get('business_date'), '2026-12-25')

        # 2) 成交后无量价重开（继续要）
        _, st_reopen = _run('c-reopen-bd', [
            ('received', ticket, {'msg_time': '2026-12-25T10:01:00+08:00'}),
            ('sent', '继续要', {'msg_time': None}),
        ])
        self.assertEqual(len(st_reopen['inquiries']), 1)
        self.assertEqual(st_reopen['inquiries'][0].get('business_date'), '2026-12-25')


class TestP0D3AndP1D2GroupPricingAndBankClassification(unittest.TestCase):
    def test_psbc_and_non_bank_policy_bank_exclusions(self) -> None:
        mixed = [
            {'bond_name': '26邮储银行CD001'},
            {'bond_name': '26邮储CD002'},
            {'bond_name': '26中国邮政储蓄CD003'},
            {'bond_name': '26交通银行CD102'},
            {'bond_name': '25浙江交通永续01'},
            {'bond_name': '25中信证券永续01'},
            {'bond_name': '25兴业证券金融债01'},
            {'bond_name': '25华能永续01'},
            {'bond_name': '25国开01'},
            {'bond_name': '25农发01'},
            {'bond_name': '25进出口01'},
            {'bond_name': '26中信银行CD149'},
            {'bond_name': '26江苏银行CD106'},
        ]
        self.assertEqual(_group_targets('大行', mixed), [0, 1, 2, 3])
        self.assertEqual(_group_targets('股份', mixed), [11])
        self.assertEqual(_group_targets('城商', mixed), [12])

    def test_valuation_anchor_and_dedup_weighting_and_1xx_cd_preserved(self) -> None:
        # 带中债估值 2.47 的 CD 批 -> 精准还原 2.47 / 2.475，而非硬编码 1.47 / 1.475
        val_cd = (
            '112602037.IB 26工商银行CD037 246D 10,000.00 卖出 中债估值:2.47 2027-03-04\n'
            '112608149.IB 26中信银行CD149 250D 10,000.00 卖出 中债估值:2.47 2027-03-08\n'
            '大行47 股份475出'
        )
        qs, rest = parse_market_quotes(val_cd)
        self.assertEqual(rest, '')
        self.assertEqual([q['ofr_yield_pct'] for q in qs], [2.47, 2.475])

        # 去重计权：1 只券同时有 ofr_yield_pct 和 yield_pct 不重复计权压过 2 只估值 2.45 的券
        dedup_qs = [
            {'bond_name': '26工商银行CD001', 'ofr_yield_pct': 1.80, 'yield_pct': 1.80},
            {'bond_name': '26中信银行CD002', 'valuation_cnbd': 2.45},
            {'bond_name': '26江苏银行CD003', 'valuation_cnbd': 2.45},
        ]
        self.assertEqual(_group_anchor(dedup_qs, [0, 1, 2]), 2.45)

        # 原无估值 7 行 26CD 测试依然 100% 保持 1.47/1.475/1.48
        raw_7 = (
            '112606102.IB 26交通银行CD102 245D 17,500.00 卖出 2027-03-03\n'
            '112602037.IB 26工商银行CD037 246D 10,000.00 卖出 2027-03-04\n'
            '112608149.IB 26中信银行CD149 250D 10,000.00 卖出 2027-03-08\n'
            '112608152.IB 26中信银行CD152 251D 10,000.00 卖出 2027-03-09\n'
            '112614106.IB 26江苏银行CD106 253D 20,000.00 卖出 2027-03-11\n'
            '112696838.IB 26成都银行CD123 253D 20,000.00 卖出 2027-03-11\n'
            '112606114.IB 26交通银行CD114 257D 30,000.00 卖出 2027-03-15\n'
            '大行47 股份475出 江苏成都48出'
        )
        qs7, rest7 = parse_market_quotes(raw_7)
        self.assertEqual(rest7, '')
        self.assertEqual([q['ofr_yield_pct'] for q in qs7], [1.47, 1.47, 1.475, 1.475, 1.48, 1.48, 1.47])

    def test_spaced_tokens_english_side_default_flip_bilateral_conflict_and_size(self) -> None:
        base_ofr = (
            '112602037.IB 26邮储银行CD037 246D 10,000.00 卖出 2027-03-04\n'
            '112608149.IB 26中信银行CD149 250D 10,000.00 卖出 2027-03-08\n'
        )
        # 空格分隔 + 英文 ofr + 带价带量
        qs, rest = parse_market_quotes(base_ofr + '大行 47 ofr 股份 475出3000')
        self.assertEqual(rest, '')
        self.assertEqual([q['ofr_yield_pct'] for q in qs], [1.47, 1.475])
        self.assertEqual(qs[1]['ofr_volume_wan'], 3000.0)

        # 显式卖出方向下写「收」冲突 -> 整句拒绝
        qs_cf, rest_cf = parse_market_quotes(base_ofr + '大行47收')
        self.assertIn('大行47收', rest_cf)
        self.assertTrue(all(q['ofr_yield_pct'] is None and q['bid_yield_pct'] is None for q in qs_cf))

        # 无表头/无方向词（side_source='default'）允许按 want 翻向并迁移默认侧 volume_wan
        base_def = (
            '112602037.IB 26工商银行CD037 246D 10,000.00 2027-03-04\n'
            '112608149.IB 26中信银行CD149 250D 20,000.00 2027-03-08\n'
        )
        qs_mix, rest_mix = parse_market_quotes(base_def + '大行47收 股份475出')
        self.assertEqual(rest_mix, '')
        self.assertEqual(qs_mix[0]['quote_side'], 'bid')
        self.assertEqual(qs_mix[0]['bid_yield_pct'], 1.47)
        self.assertEqual(qs_mix[0]['bid_volume_wan'], 10000.0)
        self.assertIsNone(qs_mix[0]['ofr_volume_wan'])
        self.assertEqual(qs_mix[1]['quote_side'], 'ofr')
        self.assertEqual(qs_mix[1]['ofr_yield_pct'], 1.475)
        self.assertEqual(qs_mix[1]['ofr_volume_wan'], 20000.0)

        # 支持「股份要30」
        qs_yao, rest_yao = parse_market_quotes(base_def + '大行47出 股份要30')
        self.assertEqual(rest_yao, '')
        self.assertEqual(qs_yao[1]['quote_side'], 'bid')
        self.assertEqual(qs_yao[1]['bid_yield_pct'], 1.30)
        self.assertEqual(qs_yao[1]['bid_volume_wan'], 20000.0)

        # 双边盘口仅更新指定侧、保持 bilateral 并同步刷新 anchor_yield_pct 与 market_prices
        base_bi = (
            '112602037.IB 26工商银行CD037 246D 1.50/1.48 1000/2000\n'
            '112608149.IB 26中信银行CD149 250D 1.52/1.50 1000/2000\n'
        )
        qs_bi, rest_bi = parse_market_quotes(base_bi + '大行47出')
        self.assertEqual(rest_bi, '')
        self.assertEqual(qs_bi[0]['quote_side'], 'bilateral')
        self.assertEqual(qs_bi[0]['bid_yield_pct'], 1.50)
        self.assertEqual(qs_bi[0]['ofr_yield_pct'], 1.47)
        self.assertEqual(qs_bi[0]['anchor_yield_pct'], 1.47)

        # 同句对同一只券命中不同价格（大行47 工商48）-> 整句原子拒绝
        base_conflict = (
            '112602037.IB 26工商银行CD037 246D 10,000.00 卖出 2027-03-04\n'
            '112608149.IB 26中信银行CD149 250D 10,000.00 卖出 2027-03-08\n'
        )
        qs_bad, rest_bad = parse_market_quotes(base_conflict + '大行47 工商48')
        self.assertIn('工商48', rest_bad)
        self.assertTrue(all(q['ofr_yield_pct'] is None for q in qs_bad))


class TestP0D4BrokerDecorGuarding(unittest.TestCase):
    def test_bare_broker_not_stripped_in_group_price_or_ticket_parties(self) -> None:
        # 1) 分组报价中「平安475出」不被剥离
        raw = (
            '112602037.IB 26工商银行CD037 246D 10,000.00 卖出 2027-03-04\n'
            '112611001.IB 26平安银行CD001 250D 10,000.00 卖出 2027-03-08\n'
            '大行47 平安475出'
        )
        qs, rest = parse_market_quotes(raw)
        self.assertEqual(rest, '')
        self.assertEqual([q['ofr_yield_pct'] for q in qs], [1.47, 1.475])
        self.assertEqual(strip_broker_decor('平安475出').strip(), '平安475出')
        self.assertEqual(strip_broker_decor('平安 475出').strip(), '平安 475出')

        # 2) 成交回单买卖方裸「平安」「中诚」绝不被剥离
        d1, _ = parse_deal_tickets('5Y 250205.IB 25国开05 2.05 5000 12.19+0 平安 出给 华夏理财')
        self.assertEqual(len(d1), 1)
        self.assertEqual(d1[0]['seller_raw'], '平安')
        self.assertEqual(d1[0]['our_direction'], 'bid')

        d2, _ = parse_deal_tickets('5Y 250205.IB 25国开05 2.05 5000 12.19+0 华夏理财 出给 中诚')
        self.assertEqual(len(d2), 1)
        self.assertEqual(d2[0]['buyer_raw'], '中诚')
        self.assertEqual(d2[0]['our_direction'], 'ofr')

        d3, _ = parse_deal_tickets('5Y 250205.IB 25国开05 2.05 5000 12.19+0\n卖方：平安\n买方：华夏理财')
        self.assertEqual(len(d3), 1)
        self.assertEqual(d3[0]['seller_raw'], '平安')

        d4, _ = parse_deal_tickets('5Y 250205.IB 25国开05 2.05 5000 12.19+0\n卖方：华夏理财\n买方：中诚')
        self.assertEqual(len(d4), 1)
        self.assertEqual(d4[0]['buyer_raw'], '中诚')

    def test_standard_broker_decor_still_stripped(self) -> None:
        self.assertEqual(strip_broker_decor('【国利】1) 25国开05 2.05').strip(), '25国开05 2.05')
        self.assertEqual(strip_broker_decor('平安 1) 25国开05 2.05').strip(), '25国开05 2.05')
        self.assertEqual(strip_broker_decor('信唐 4) 3.74Y 102483880.IB').strip(), '3.74Y 102483880.IB')
        self.assertEqual(strip_broker_decor('[国利] 点').strip(), '点')
        self.assertEqual(strip_broker_decor('国利：好的').strip(), '好的')
        self.assertEqual(strip_broker_decor('5Y 250205.IB 25国开05 2.01 ofr 3000 国利').strip(), '5Y 250205.IB 25国开05 2.01 ofr 3000')
        self.assertEqual(strip_broker_decor('【国利】\n1) 25国开01 2.01 1000 bid').strip(), '25国开01 2.01 1000 bid')


class TestP0D5TimestampedQuoteFixes(unittest.TestCase):
    def test_timestamp_variants_and_zero_bare_decimal_pollution(self) -> None:
        # 1) 0.85 不得变成 8500 万买量
        qs1, _ = parse_market_quotes('2.52Y(休2) 102681199.IB 26赣国资MTN003 2.4/-- 中债估值 2.41 13:16:07 0.85 ofr')
        self.assertEqual(len(qs1), 1)
        self.assertEqual(qs1[0]['bid_yield_pct'], 2.4)
        self.assertEqual(qs1[0]['ofr_yield_pct'], 0.85)
        self.assertIsNone(qs1[0]['bid_volume_wan'])

        # 2) 无时间戳时，单斜杠尾量同样严禁收裸小数或紧跟 ofr/bid 的 token
        qs_no_ts, _ = parse_market_quotes('2.52Y 102681199.IB 26赣国资MTN003 2.4/-- 0.85 ofr 中债估值 2.41')
        self.assertEqual(len(qs_no_ts), 1)
        self.assertIsNone(qs_no_ts[0]['bid_volume_wan'])

        # 3) 13:16:07 1.82 ofr 2000*
        qs2, _ = parse_market_quotes(
            '2.52Y(休2) 102681199.IB 26赣国资MTN003 1.6500(*)/1.6400(*) 2000*/3000* 中债估值 1.6462 13:16:07 1.82 ofr 2000*'
        )
        self.assertEqual((qs2[0]['bid_yield_pct'], qs2[0]['ofr_yield_pct'], qs2[0]['ofr_volume_wan']), (1.65, 1.82, 2000.0))

        # 4) 13:16:07 1.82 ofr 行权
        qs3, _ = parse_market_quotes(
            '2.52Y(休2) 102681199.IB 26赣国资MTN003 1.6500(*)/1.6400(*) 2000*/3000* 中债估值 1.6462 13:16:07 1.82 ofr 行权'
        )
        self.assertEqual((qs3[0]['ofr_yield_pct'], qs3[0]['exercise_flag']), (1.82, '行权'))

        # 5) 13:16:07 ofr 1.82 2000
        qs4, _ = parse_market_quotes(
            '2.52Y(休2) 102681199.IB 26赣国资MTN003 1.6500(*)/1.6400(*) 2000*/3000* 中债估值 1.6462 13:16:07 ofr 1.82 2000'
        )
        self.assertEqual((qs4[0]['ofr_yield_pct'], qs4[0]['ofr_volume_wan']), (1.82, 2000.0))

        # 6) 时间戳更新优先级高于 net/full price_plan
        qs5, _ = parse_market_quotes(
            '2.52Y(休2) 102681199.IB 26赣国资MTN003 净价99.5/净价99.8 2000/3000 中债估值 2.10 13:16:07 1.82 ofr 2000*'
        )
        self.assertEqual(qs5[0]['quote_side'], 'bilateral')
        self.assertEqual(qs5[0]['ofr_yield_pct'], 1.82)
        self.assertEqual(qs5[0]['ofr_volume_wan'], 2000.0)
        self.assertEqual(qs5[0]['market_prices']['bid']['kind'], 'N')
        self.assertEqual(qs5[0]['market_prices']['ofr'], {'kind': 'Y', 'value': 1.82})

        # 7) 2.4/ofr* --/3000* ... 13:16:07 ofr 正确落位（不误判为 bid 且不把 3000 写给买量）
        qs6, _ = parse_market_quotes(
            '2.52Y(休2) 102681199.IB 26赣国资MTN003 2.4/ofr* --/3000* 中债估值 2.41 13:16:07 ofr'
        )
        self.assertEqual(qs6[0]['quote_side'], 'bilateral')
        self.assertEqual(qs6[0]['side_source'], 'explicit')
        self.assertEqual(qs6[0]['bid_yield_pct'], 2.4)
        self.assertIsNone(qs6[0]['ofr_yield_pct'])
        self.assertIsNone(qs6[0]['bid_volume_wan'])
        self.assertEqual(qs6[0]['ofr_volume_wan'], 3000.0)


class TestP0D6BondYearAndSpokenRatePhraseFilter(unittest.TestCase):
    def test_bond_year_yy_plus_2_and_old_treasury_and_enrichment_fallback(self) -> None:
        pat_2026 = _bond_year_pat(date(2026, 12, 25))
        self.assertIn('27', pat_2026)
        self.assertIn('28', pat_2026)
        self.assertNotIn('48', pat_2026)

        for good in ('27国债01', '27工行CD001', '28国开01', '09国债20', '10附息国债14', '25进出口', '26出海01', '26成都银行CD123'):
            with self.subTest(good=good):
                self.assertEqual([m[0] for m in _bond_name_matches(good)], [good])
                self.assertTrue(bool(list(_bond_name_matches(good, NEW_BOND_NAME_RE))) or good == '25进出口')

        for masked in ('27国债01', '27工行CD001', '09国债20', '10附息国债14'):
            with self.subTest(masked=masked):
                self.assertIsNotNone(_SPOT_DIR_BOND_FALLBACK_RE.search(masked))

    def test_spoken_rate_phrases_never_create_fake_bonds(self) -> None:
        bad_phrases = (
            '14出三千万', '14左右的', '14出掉', '14点掉', '14可以的',
            '14附近的', '14报价', '14卖方', '14买方', '14卖掉了', '14给我一笔',
            '48出', '江苏成都48出',
        )
        for phrase in bad_phrases:
            with self.subTest(phrase=phrase):
                self.assertEqual([m[0] for m in _bond_name_matches(phrase)], [])
                self.assertEqual([m[0] for m in _bond_name_matches(phrase, NEW_BOND_NAME_RE)], [])
                res = process_spot_message(_msg(f'bad-{phrase}', phrase, 'received', conv=f'c-{phrase}'))
                self.assertEqual(res['state']['inquiries'], [])


class TestP1D1AndP1D5DisplayProjectionAndBusinessSheets(unittest.TestCase):
    def test_bind_directed_counter_offers_fallback_when_state_inquiries_empty(self) -> None:
        msg = _msg('m-dir', '25首创集MTN001\n2.27行权 5000 给你', 'received')
        inq = {
            'inquiry_id': 'si-1',
            'updated_message_id': 'm-dir',
            'related_quote_ids': ['sq-1'],
        }
        result = {
            'issues': [],
            'deal_results': [],
            'quote_results': [{'quote_id': 'sq-1'}],
            'current_results': [inq],
            'final_results': [copy.deepcopy(inq)],
            'message_analysis': {'target_inquiry_ids': ['si-1'], 'gate_reasons': []},
        }
        self.assertEqual(bind_directed_counter_offers(msg, result, {}), {'sq-1': 'si-1'})

    def test_project_spot_display_records_book_before_tail_and_type_cleanup(self) -> None:
        records = [
            {
                'intent': '行情',
                'quote_id': 'sq-10',
                'code': '250205.IB',
                'name': '25国开05',
                'bid': None,
                'bid_type': '收益率',  # 脏类型，应被清理
                'bid_qty': None,
                'ofr': 2.02,
                'ofr_type': '收益率',
                'ofr_qty': 3000.0,
                'book_before_tail': {
                    'bid_yield_pct': 2.05,
                    'bid_volume_wan': 2000.0,
                    'ofr_yield_pct': 2.04,
                    'ofr_volume_wan': 3000.0,
                },
            },
            {
                'intent': '询价',
                'inq_id': 'si-10',
                'side': 'bid',
                'own_price': 2.05,
                'form': '收益率',
                'own_price_type': None,
                'bid': None,
                'bid_type': '收益率',
                'ofr': None,
                'ofr_type': '净价',
            },
        ]
        out = project_spot_display_records(records, _msg('m-proj', 'test'), {'message_analysis': {}}, {})
        self.assertEqual(len(out), 3)
        head, tail, inq_row = out
        self.assertEqual(head['_source'], '同一报价的原盘口')
        self.assertEqual((head['bid'], head['ofr']), (2.05, 2.04))
        self.assertEqual(tail['_source'], '同一报价的末句更新')
        # 末句只改卖侧时，原盘口未动的买侧保留展示
        self.assertEqual((tail['bid'], tail['bid_qty'], tail['ofr']), (2.05, 2000.0, 2.02))
        self.assertEqual(inq_row['own_price_type'], '收益率')
        self.assertIsNone(inq_row['bid_type'])
        self.assertIsNone(inq_row['ofr_type'])

    def test_business_view_passes_book_before_tail(self) -> None:
        msg = _msg('m-bv', '5Y 250205.IB 25国开05 2.05/2.03 2000/3000', 'received')
        before_snap = {'bid_yield_pct': 2.05, 'ofr_yield_pct': 2.04, 'bid_volume_wan': 2000.0, 'ofr_volume_wan': 3000.0}
        engine_res = {
            'message_intents': ['NEW_QUOTE'],
            'message_analysis': {'primary_intent': 'NEW_QUOTE'},
            'quote_results': [{
                'quote_id': 'sq-1',
                'status': 'active',
                'message_direction': 'received',
                'book_before_tail': before_snap,
                'fields': {
                    'bond_code': '250205', 'market': 'IB', 'bond_name': '25国开05',
                    'quote_side': 'bilateral', 'bid_yield_pct': 2.05, 'ofr_yield_pct': 2.03,
                    'bid_volume_wan': 2000.0, 'ofr_volume_wan': 3000.0,
                },
            }],
            'current_results': [],
            'deal_results': [],
            'issues': [],
        }
        rows = build_bond_business_rows(engine_res, message=msg)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].get('book_before_tail'), before_snap)

    def test_business_sheets_no_ghost_revision_and_volume_lots_rendering(self) -> None:
        builder = SpotBusinessSheetBuilder()
        # 1) deal_revisions[status='confirmed'] 在 state.deals 缺失且无有效字段 -> 不产空幽灵行
        msg_rev = _msg('m-rev', '好的', 'received')
        res_ghost = {
            'message_intents': ['ACK'],
            'message_analysis': {
                'primary_intent': 'ACK',
                'deal_revisions': [{'deal_id': 'bd-missing', 'status': 'confirmed', 'version': 2}],
            },
            'quote_results': [], 'current_results': [], 'deal_results': [], 'issues': [],
        }
        builder.add_message(msg_rev, res_ghost, state={'deals': [], 'inquiries': [], 'quotes': []})
        self.assertEqual(builder.receipt_rows, [])

        # 2) volume_lots 异条件分档渲染
        msg_lot = _msg('m-lot', '5Y 250205.IB 25国开05 --/2.05* --/2000(*,行权)+2500*', 'received')
        res_lot = process_spot_message(msg_lot)
        builder.add_message(msg_lot, res_lot, state=res_lot['state'])
        self.assertEqual(len(builder.quote_rows), 1)
        qrow = builder.quote_rows[0]
        self.assertEqual(qrow['ofr_volume_wan'], 2000.0)
        self.assertEqual(qrow['ofr_volume_parts'], '2000(行权) / 2500')
        self.assertIn('异条件分档', qrow['parse_note'])


class TestP1D3MultiFieldDealAmendment(unittest.TestCase):
    def test_settle_amend_re_does_not_swallow_comma(self) -> None:
        self.assertIsNone(_SETTLE_AMEND_RE.fullmatch('清算改为明天+0，价格改为2.30'))
        self.assertIsNone(_SETTLE_AMEND_RE.fullmatch('清算改为明天+0,改为行权'))
        self.assertIsNotNone(_SETTLE_AMEND_RE.fullmatch('清算改为明天+0'))

    def test_multi_field_deal_amendments_atomic_with_and_without_ref(self) -> None:
        ticket = '【国利】1) 250205.IB 25国开05 2.05 5000 12.25+0 兴银理财 出给 华夏理财'
        # 1) 明确引用单笔成交：清算+价格 原子修改且仅升 1 版
        r1 = process_spot_message(_msg('mf-1', ticket, 'received', conv='c-mf1'))
        r2 = process_spot_message(
            _msg('mf-2', '清算改为明天+0，价格改为2.30', 'sent', conv='c-mf1', reply_to='mf-1', msg_time='2026-12-25T10:05:00+08:00'),
            r1['state'],
        )
        d = r2['state']['deals'][0]
        self.assertIn('DEAL_AMEND', r2['message_intents'])
        self.assertEqual(d['version'], 2)
        self.assertEqual(d['fields']['settlement_raw'], '明天+0')
        self.assertEqual(d['fields']['yield_pct'], 2.30)

        # 2) 无引用时含价格修订：整条原子拒绝（DEAL_LOCKED），清算也不得部分落账
        r1b = process_spot_message(_msg('mf-b1', ticket, 'received', conv='c-mfb'))
        r2b = process_spot_message(
            _msg('mf-b2', '清算改为明天+0，价格改为2.30', 'sent', conv='c-mfb', msg_time='2026-12-25T10:05:00+08:00'),
            r1b['state'],
        )
        db = r2b['state']['deals'][0]
        self.assertIn('DEAL_LOCKED', r2b['message_analysis'].get('gate_reasons') or [])
        self.assertEqual(db['version'], 1)
        self.assertEqual(db['fields']['settlement_raw'], '12.25+0')
        self.assertEqual(db['fields']['yield_pct'], 2.05)

        # 3) 清算+行权（无需价格）：原子修改且仅升 1 版
        r1c = process_spot_message(_msg('mf-c1', ticket, 'received', conv='c-mfc'))
        r2c = process_spot_message(
            _msg('mf-c2', '清算改为明天+0，改为行权', 'sent', conv='c-mfc', reply_to='mf-c1', msg_time='2026-12-25T10:05:00+08:00'),
            r1c['state'],
        )
        dc = r2c['state']['deals'][0]
        self.assertIn('DEAL_AMEND', r2c['message_intents'])
        self.assertEqual(dc['version'], 2)
        self.assertEqual(dc['fields']['settlement_raw'], '明天+0')
        self.assertEqual(dc['fields']['exercise_flag'], '行权')

        # 4) 数量+价格（带引用）：原子修改且仅升 1 版
        r1d = process_spot_message(_msg('mf-d1', ticket, 'received', conv='c-mfd'))
        r2d = process_spot_message(
            _msg('mf-d2', '数量改为3000，价格改为2.28', 'sent', conv='c-mfd', reply_to='mf-d1', msg_time='2026-12-25T10:05:00+08:00'),
            r1d['state'],
        )
        dd = r2d['state']['deals'][0]
        self.assertIn('DEAL_AMEND', r2d['message_intents'])
        self.assertEqual(dd['version'], 2)
        self.assertEqual(dd['fields']['volume_wan'], 3000.0)
        self.assertEqual(dd['fields']['yield_pct'], 2.28)

        # 5) 含锁定方向项：整条原子拒绝，不得部分改清算
        r1e = process_spot_message(_msg('mf-e1', ticket, 'received', conv='c-mfe'))
        r2e = process_spot_message(
            _msg('mf-e2', '清算改为明天+0，方向改为卖出', 'sent', conv='c-mfe', reply_to='mf-e1', msg_time='2026-12-25T10:05:00+08:00'),
            r1e['state'],
        )
        de = r2e['state']['deals'][0]
        self.assertIn('DEAL_LOCKED', r2e['message_analysis'].get('gate_reasons') or [])
        self.assertEqual(de['version'], 1)
        self.assertEqual(de['fields']['settlement_raw'], '12.25+0')


class TestP2SandboxImportGuards(unittest.TestCase):
    def test_spot_context_submodules_have_dify_sandbox_guards_and_no_os_import(self) -> None:
        base = pathlib.Path(__file__).resolve().parent.parent / 'huaxia' / 'spot_context'
        for mod in SPOT_CONTEXT_INLINE_MODULES:
            src = (base / mod).read_text(encoding='utf-8')
            tree = ast.parse(src)
            for node in tree.body:
                if isinstance(node, (ast.Import, ast.ImportFrom)):
                    names = [a.name for a in node.names] if isinstance(node, ast.Import) else [node.module or '']
                    self.assertFalse(any(n == 'os' or n.startswith('os.') for n in names), f'{mod}: forbidden os import')
                    if mod != 'constants.py':
                        self.assertFalse(
                            any(n.startswith('huaxia.') for n in names),
                            f'{mod}: unguarded top-level huaxia import {names}',
                        )
            if mod != 'constants.py':
                self.assertIn("globals().get('_DIFY_SANDBOX')", src, f'{mod}: missing _DIFY_SANDBOX guard')


if __name__ == '__main__':
    unittest.main()
