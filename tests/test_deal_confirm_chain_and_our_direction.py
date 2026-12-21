"""W1 本轮（2026-12-13）回归：同一笔交易的确认链并单、成交后的纯补充信息门闩、我方方向冲突、OCR 连续 O/l。

口径：AGENTS.md（确认链算同一笔，业务 2026-12-13 裁决；每个成交编号最多吸收一张中介成交单；
引用或明确改口才进入改成交；我方方向矛盾不拍板）、docs/现券成交锁定与改成交-开发修改说明.md、docs/应答语语义口径.md。
DL-01~10 见 tests/test_spot_deal_volume_routing.py（本文件不重复）。全部离线，只调本地引擎。
"""
from __future__ import annotations

import unittest

from huaxia.ocr_normalize import normalize_ocr_text
from huaxia.spot_bond_context import process_spot_message

Q = '242580017 25农行永续债01BC 2.23 5000 bid'
DONE = 'done'
DC = ('（二次成交确认）\n债券代码:242580017.IB 债券名称:25农行永续债01BC 金额:5000 价格:2.23 交易方向:bid DONE,'
      '交易要素已二次确认，请录入成交并下发成交明细')
TK = '【平安】1) 4.44Y + N 242580017 25农行永续债01BC 2.23行权 5000 12.19+0 兴银理财 出给 中国'


def run(conv, turns):
    st, outs = None, []
    for k, t in enumerate(turns):
        d, txt = t[0], t[1]
        m = {'message_id': f'{conv}-{k}', 'conversation_id': conv, 'sender_id': 'our' if d == 'sent' else 'peer', 'message_direction': d,
             'message_time': f'2026-12-11T10:{k:02d}:00+08:00', 'raw_text': txt}
        m.update(t[2] if len(t) > 2 else {})
        r = process_spot_message(m, st)
        st = r['state']
        outs.append(r)
    return outs, st


def chain_of(deal):
    c = deal.get('confirmation_chain') or (deal.get('fields') or {}).get('confirmation_chain') or []
    return [(x.get('stage'), x.get('message_id')) for x in c]


def core(deal):
    f = deal['fields']
    return (f.get('bond_name'), f.get('our_direction'), f.get('yield_pct'), f.get('volume_wan'))


# ---------------------------------------------------------------------------
# 1. 确认链
# ---------------------------------------------------------------------------
class ConfirmChainTests(unittest.TestCase):
    def _assert_one_confirmed_deal(self, conv, turns, stages):
        outs, st = run(conv, turns)
        self.assertEqual(len(st['deals']), 1, [d['deal_id'] for d in st['deals']])
        deal = st['deals'][0]
        ids = {d['deal_id'] for o in outs for d in (o.get('deal_results') or [])}
        self.assertEqual(ids, {deal['deal_id']}, '确认链各阶段都指向同一成交编号')
        self.assertEqual(deal['status'], 'confirmed')
        self.assertEqual(core(deal), ('25农行永续债01BC', 'bid', 2.23, 5000.0))
        self.assertEqual(deal['fields'].get('counterparty_name'), '兴银理财', '对手由中介成交单补充')
        self.assertEqual(deal['fields'].get('settlement_raw'), '12.19+0', '清算由中介成交单补充')
        self.assertEqual(chain_of(deal), [(s, f'{conv}-{i}') for s, i in stages])
        self.assertEqual(len(st['inquiries']), 1)
        self.assertEqual(st['inquiries'][0]['status'], 'filled')
        self.assertEqual(st['inquiries'][0]['fields']['filled_volume_wan'], 5000.0)
        return outs, st

    def test_oral_done_then_broker_ticket(self):
        outs, _ = self._assert_one_confirmed_deal('c1', [('sent', Q), ('received', DONE), ('received', TK)], [('oral_done', 1), ('broker_ticket', 2)])
        self.assertEqual(outs[1]['deal_results'][0]['status'], 'matched', '口头 done 阶段为待确认')

    def test_double_confirm_then_broker_ticket(self):
        self._assert_one_confirmed_deal('c2', [('sent', Q), ('received', DC), ('received', TK)], [('double_confirm', 1), ('broker_ticket', 2)])

    def test_oral_done_double_confirm_broker_ticket_d4_shape(self):
        self._assert_one_confirmed_deal('c3', [('sent', Q), ('received', DONE), ('received', DC), ('received', TK)],
                                        [('oral_done', 1), ('double_confirm', 2), ('broker_ticket', 3)])

    def test_identical_unnumbered_tickets_keep_one_deal(self):
        outs, st = run('c4', [('sent', Q), ('received', TK), ('received', TK)])
        self.assertEqual(len(st['deals']), 1)
        self.assertEqual(st['deals'][0], outs[1]['deal_results'][0])
        self.assertFalse(outs[2]['deal_results'])

    def test_double_confirm_then_repeated_ticket_preserves_one_chain(self):
        outs, st = run('c5', [('sent', Q), ('received', DC), ('received', TK), ('received', TK)])
        self.assertEqual(len(st['deals']), 1)
        first = st['deals'][0]
        self.assertEqual(chain_of(first), [('double_confirm', 'c5-1'), ('broker_ticket', 'c5-2')])
        self.assertEqual(first, outs[2]['deal_results'][0])
        self.assertFalse(outs[-1]['deal_results'])

    def test_mismatched_confirmations_not_absorbed(self):
        cases = {
            '量不一致 2000/1000': ('c6', [('sent', Q), ('received', DC.replace('金额:5000', '金额:2000')), ('received', TK.replace(' 5000 ', ' 1000 '))]),
            '价不一致 2.23/2.24': ('c7', [('sent', Q), ('received', DC), ('received', TK.replace('2.23行权', '2.24行权'))]),
            '口头done后量不一致': ('c8', [('sent', Q), ('received', DONE), ('received', TK.replace(' 5000 ', ' 1000 '))]),
        }
        for label, (conv, turns) in cases.items():
            with self.subTest(label):
                outs, st = run(conv, turns)
                self.assertEqual(len(st['deals']), 2, label)
                a, b = st['deals']
                self.assertNotEqual(a['deal_id'], b['deal_id'])
                self.assertEqual(len(chain_of(a)), 1)
                self.assertEqual(chain_of(b), [('broker_ticket', f'{conv}-2')])
                self.assertIsNone(a['fields'].get('counterparty_name'), '不并入时前一笔不得被成交单补写对手')

    def test_referenced_ticket_still_amends(self):
        outs, st = run('r1', [('sent', Q), ('received', TK), ('received', TK.replace(' 5000 ', ' 3000 '), {'reply_to_message_id': 'r1-1'})])
        self.assertEqual(len(st['deals']), 1)
        self.assertIn('DEAL_AMEND', outs[-1]['message_intents'])
        self.assertEqual(st['deals'][0]['fields']['volume_wan'], 3000.0)
        self.assertEqual(st['deals'][0]['fields']['yield_pct'], 2.23)

    def test_referenced_ticket_amend_keeps_inquiry_fill_consistent(self):
        _, st = run('r1b', [('sent', Q), ('received', TK), ('received', TK.replace(' 5000 ', ' 3000 '), {'reply_to_message_id': 'r1b-1'})])
        self.assertEqual(st['inquiries'][0]['fields']['filled_volume_wan'], st['deals'][0]['fields']['volume_wan'],
                         '改成交改了量后，询价已成交量应与成交一致')

    def test_declared_correction_ticket_still_amends(self):
        for prefix in ('更正：', '改一下 ', '刚才那笔更正为 '):
            with self.subTest(prefix=prefix):
                outs, st = run('r2', [('sent', Q), ('received', TK), ('received', prefix + TK.replace(' 5000 ', ' 3000 '))])
                self.assertEqual(len(st['deals']), 1, '已声明改口的成交单走改成交，不新开成交编号')
                self.assertEqual(st['deals'][0]['fields']['volume_wan'], 3000.0)

    def test_settlement_amend_phrasings(self):
        for text in ('明天+0', '清算改为明天+0', '改清算明天+0'):
            with self.subTest(text=text):
                outs, st = run('r5', [('sent', Q), ('received', TK), ('sent', text, {'reply_to_message_id': 'r5-1'})])
                d = st['deals'][0]['fields']
                self.assertEqual(d.get('settlement_raw'), '明天+0')
                self.assertEqual(d.get('counterparty_name'), '兴银理财', '改清算不得把清算文本写进对手方')
                self.assertEqual((d['yield_pct'], d['volume_wan'], d['our_direction']), (2.23, 5000.0, 'bid'))


# ---------------------------------------------------------------------------
# 1b. 确认链吸收还要比交易对手与清算（用户新口径 2026-12-13，W1 实现中）
# ---------------------------------------------------------------------------
TK_ZY = TK.replace('兴银理财', '招银理财')
DC_FULL = DC + ' 交易对手:兴银理财 清算速度:12.19+0'


class ConfirmChainCounterpartySettlementTests(unittest.TestCase):
    def test_a_second_ticket_with_other_counterparty_is_new_deal(self):
        outs, st = run('cs-a', [('sent', Q), ('received', DONE), ('received', TK), ('received', TK_ZY)])
        self.assertEqual(len(st['deals']), 2)
        first, second = st['deals']
        self.assertEqual(chain_of(first), [('oral_done', 'cs-a-1'), ('broker_ticket', 'cs-a-2')])
        self.assertEqual(first['fields']['counterparty_name'], '兴银理财')
        self.assertEqual(second['fields']['counterparty_name'], '招银理财')
        self.assertEqual(chain_of(second), [('broker_ticket', 'cs-a-3')])
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in outs[-1]['issues']])
        self.assertEqual(st['deals'][0], outs[-2]['deal_results'][0])
        self.assertNotEqual(st['deals'][1]['deal_id'], st['deals'][0]['deal_id'])
        self.assertIsNone(st['deals'][1].get('inquiry_id'))
        self.assertEqual(outs[-1]['deal_results'], [st['deals'][1]])

    def test_a_confirmation_with_counterparty_then_ticket_with_other_counterparty_not_absorbed(self):
        # 无论是否已有中介单：两边都写了对手且不一致 -> 不吸收
        outs, st = run('cs-a2', [('sent', Q), ('received', DC_FULL), ('received', TK_ZY)])
        self.assertEqual(outs[1]['deal_results'][0]['fields'].get('counterparty_name'), '兴银理财',
                         '前提：二次确认单里的“交易对手:”应被解析（字段写法为假定，待 W1 确认）')
        self.assertEqual(len(st['deals']), 2, [chain_of(d) for d in st['deals']])
        self.assertEqual([d['fields'].get('counterparty_name') for d in st['deals']], ['兴银理财', '招银理财'])
        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in outs[-1]['issues']])
        self.assertEqual(st['deals'][0], outs[-2]['deal_results'][0])
        self.assertNotEqual(st['deals'][1]['deal_id'], st['deals'][0]['deal_id'])
        self.assertIsNone(st['deals'][1].get('inquiry_id'))
        self.assertEqual(outs[-1]['deal_results'], [st['deals'][1]])

    def test_settlement_change_updates_the_same_trade(self):
        for other in ('12.20+0', '12.19+1'):
            with self.subTest(ticket_settlement=other):
                dc = DC + ' 清算速度:12.19+0'
                outs, st = run('cs-b', [('sent', Q), ('received', dc), ('received', TK.replace('12.19+0', other))])
                self.assertEqual(outs[1]['deal_results'][0]['fields'].get('settlement_raw'), '12.19+0',
                                 '前提：二次确认单里的“清算速度:”应被解析（字段写法为假定，待 W1 确认）')
                self.assertEqual(len(st['deals']), 1, [chain_of(d) for d in st['deals']])
                deal = st['deals'][0]
                self.assertEqual(deal['deal_id'], outs[1]['deal_results'][0]['deal_id'])
                self.assertEqual(deal['fields'].get('settlement_raw'), other)
                self.assertEqual(chain_of(deal), chain_of(outs[1]['deal_results'][0]) + [('broker_ticket', 'cs-b-2')])
                self.assertEqual(deal['fields']['clearing_time'], other)

    def test_b_same_settlement_is_absorbed(self):
        dc = DC + ' 清算速度:12.19+0'
        outs, st = run('cs-b2', [('sent', Q), ('received', dc), ('received', TK)])
        self.assertEqual(len(st['deals']), 1)
        self.assertEqual(chain_of(st['deals'][0]), [('double_confirm', 'cs-b2-1'), ('broker_ticket', 'cs-b2-2')])

    def test_c_one_side_missing_is_filled_by_ticket(self):
        outs, st = run('cs-c', [('sent', Q), ('received', DC), ('received', TK)])
        self.assertEqual(len(st['deals']), 1)
        f = st['deals'][0]['fields']
        self.assertEqual((f.get('counterparty_name'), f.get('settlement_raw')), ('兴银理财', '12.19+0'))
        # 口头 done（无对手无清算）同理
        outs, st = run('cs-c2', [('sent', Q), ('received', DONE), ('received', TK_ZY)])
        self.assertEqual(len(st['deals']), 1)
        self.assertEqual(st['deals'][0]['fields'].get('counterparty_name'), '招银理财')

    def test_explicit_or_referenced_correction_respects_fixed_institution(self):
        cases = {
            '更正对手': ('cs-d1', [('sent', Q), ('received', DONE), ('received', TK), ('received', '更正对手为招银理财'), ('received', TK_ZY)],
                     ('counterparty_name', '招银理财')),
            '引用改对手': ('cs-d2', [('sent', Q), ('received', DONE), ('received', TK), ('received', TK_ZY, {'reply_to_message_id': 'cs-d2-2'})],
                      ('counterparty_name', '招银理财')),
            '更正清算': ('cs-d3', [('sent', Q), ('received', DC + ' 清算速度:12.19+0'), ('received', '清算更正为12.20+0'), ('received', TK.replace('12.19+0', '12.20+0'))],
                     ('settlement_raw', '12.20+0')),
        }
        for label, (conv, turns, (field, value)) in cases.items():
            with self.subTest(label):
                outs, st = run(conv, turns)
                separate_receipt = field == 'counterparty_name' and len(turns[-1]) == 2
                self.assertEqual(len(st['deals']), 2 if separate_receipt else 1, f'{label}: 有改口或引用应走改成交，不新开 {[chain_of(d) for d in st["deals"]]}')
                if field == 'counterparty_name':
                    original = outs[2]['deal_results'][0]
                    self.assertNotEqual(original['fields'][field], value)
                    self.assertEqual(st['deals'][0], original)
                    self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [issue['code'] for issue in outs[-1]['issues']])
                    if separate_receipt:
                        self.assertIn('DEAL_COUNTERPARTY_CONFLICT', [i['code'] for i in outs[-2]['issues']])
                        self.assertFalse(outs[-2]['deal_results'])
                        other, = outs[-1]['deal_results']
                        self.assertEqual(other, st['deals'][1])
                        self.assertEqual(other['fields'][field], value)
                        self.assertNotEqual(other['deal_id'], original['deal_id'])
                        self.assertIsNone(other.get('inquiry_id'))
                    else:
                        self.assertFalse(outs[-1]['deal_results'])
                else:
                    self.assertEqual(st['deals'][0]['fields'].get(field), value)
                self.assertEqual(core(st['deals'][0]), ('25农行永续债01BC', 'bid', 2.23, 5000.0))
    def test_confirmation_tail_label_variants_are_parsed(self):
        # W1 口径：「交易对手/对手方/对手」「清算速度/清算日期/清算/交割日期/交割」+ 半/全角冒号；无标签裸写「12.19+0 X 出给 中国」也认
        for tail in ('交易对手:兴银理财 清算速度:12.19+0', '对手方：兴银理财 清算日期：12.19+0', '对手:兴银理财 交割:12.19+0',
                     '交易对手：兴银理财 交割日期:12.19+0', '12.19+0 兴银理财 出给 中国'):
            with self.subTest(tail=tail):
                outs, st = run('cs-lbl', [('sent', Q), ('received', DC + ' ' + tail)])
                f = st['deals'][0]['fields']
                self.assertEqual(f.get('counterparty_name'), '兴银理财')
                self.assertEqual(f.get('settlement_raw') or f.get('clearing_time'), '12.19+0')
        _, st = run('cs-lbl0', [('sent', Q), ('received', DC)])
        self.assertIsNone(st['deals'][0]['fields'].get('counterparty_name'), '真实样例没有这两项时为空')
        self.assertIsNone(st['deals'][0]['fields'].get('settlement_raw'))

    def test_session_metadata_counterparty_is_not_a_written_counterparty(self):
        # 会话元数据里的对方名称（如“经纪商”）不算单子上写了对手，不能据此拒绝吸收
        meta = {'counterparty_name': '经纪商'}
        for first in (DC, DONE):
            with self.subTest(first=first[:8]):
                outs, st = run('cs-meta', [('sent', Q, meta), ('received', first, meta), ('received', TK, meta)])
                self.assertEqual(outs[1]['deal_results'][0]['fields'].get('counterparty_name'), '经纪商',
                                 '前提：第一阶段成交的对手名来自会话元数据')
                self.assertEqual(len(st['deals']), 1, [chain_of(d) for d in st['deals']])
                self.assertEqual(st['deals'][0]['fields'].get('counterparty_name'), '兴银理财')
                self.assertEqual(st['deals'][0]['status'], 'confirmed')

    def test_relative_settlement_days_resolved_by_message_date(self):
        # 相对清算日按消息日期解析。经济含义不同时才记清算修改，均沿用首次成交。
        cases = (('今天+0', '12.11+0', False), ('明天+0', '12.12+0', False), ('后天+0', '12.13+0', False),
                 ('明天+0', '12.13+0', True), ('明天+1', '12.12+0', True), ('T+1', '12.12+0', True))
        for dc_st, tk_st, settlement_changed in cases:
            with self.subTest(dc=dc_st, ticket=tk_st):
                results, st = run('cs-rel', [('sent', Q), ('received', DC + ' 清算速度:' + dc_st), ('received', TK.replace('12.19+0', tk_st))])
                self.assertEqual(len(st['deals']), 1, [chain_of(d) for d in st['deals']])
                self.assertEqual(bool(results[-1]['amendment_results']), settlement_changed)
                self.assertEqual(st['deals'][0]['fields']['settlement_raw'], tk_st)
                self.assertEqual(st['deals'][0]['deal_id'], results[1]['deal_results'][0]['deal_id'])
                self.assertEqual(chain_of(st['deals'][0]), [('double_confirm', 'cs-rel-1'), ('broker_ticket', 'cs-rel-2')])


# ---------------------------------------------------------------------------
# 1c. 改清算的入口
# ---------------------------------------------------------------------------
class SettlementAmendEntryTests(unittest.TestCase):
    def test_unique_deal_without_open_inquiry_amends_without_reference(self):
        for text, expect in (('改清算明天+0', '明天+0'), ('清算改为12.20+0', '12.20+0')):
            with self.subTest(text=text):
                outs, st = run('se1', [('sent', Q), ('received', TK), ('sent', text)])
                self.assertIn('DEAL_AMEND', outs[-1]['message_intents'])
                f = st['deals'][0]['fields']
                self.assertEqual(f.get('settlement_raw'), expect)
                self.assertEqual((f['counterparty_name'], f['yield_pct'], f['volume_wan'], f['our_direction']), ('兴银理财', 2.23, 5000.0, 'bid'))
                self.assertEqual(len(st['inquiries']), 1)

    def test_two_deals_without_reference_are_locked(self):
        outs, st = run('se2', [('sent', Q), ('received', TK + ' 约定号: 81357001'), ('received', TK + ' 约定号: 81357002'), ('sent', '改清算明天+0')])
        self.assertEqual({d['fields']['agreement_no'] for d in st['deals']}, {'81357001', '81357002'})
        self.assertIn('DEAL_LOCKED', outs[-1]['message_analysis'].get('gate_reasons') or [])
        self.assertEqual([d['fields'].get('settlement_raw') for d in st['deals']], ['12.19+0', '12.19+0'])

    def test_open_inquiry_nearby_takes_the_settlement_not_the_deal(self):
        outs, st = run('se3', [('sent', Q), ('received', TK), ('sent', '102580580.IB 25滹沱新投MTN002B 2.70 bid 2000'), ('sent', '改清算明天+0')])
        self.assertEqual(st['deals'][0]['fields'].get('settlement_raw'), '12.19+0', '旁边有未结案询价时不抢已成交的券')
        open_inq = next(i for i in st['inquiries'] if i['status'] != 'filled')
        self.assertEqual(open_inq['fields'].get('settlement_raw'), '明天+0')

    def test_inquiry_stage_settlement_change_writes_inquiry(self):
        for turns, expect in (([('sent', Q), ('received', '2.23 5000'), ('sent', '改清算明天+0')], '明天+0'),
                              ([('sent', Q), ('sent', '清算改为明天+1')], '明天+1')):
            with self.subTest(text=turns[-1][1]):
                outs, st = run('se4', turns)
                self.assertEqual(st['deals'], [])
                self.assertEqual(st['inquiries'][0]['fields'].get('settlement_raw'), expect)
                self.assertNotEqual(st['inquiries'][0]['status'], 'matched')
                f = st['inquiries'][0]['fields']
                self.assertEqual((f['yield_pct'], f['our_direction']), (2.23, 'bid'))


# ---------------------------------------------------------------------------
# 2. 成交后只发补充信息
# ---------------------------------------------------------------------------
class PostDealBareSupplementTests(unittest.TestCase):
    def test_bare_settlement_or_bond_name_after_deal_is_locked(self):
        for side, text in (('sent', '明天+0'), ('received', '对手做+1'), ('received', '25农行永续债01BC'), ('sent', '25农行永续债01BC'),
                           ('sent', '242580017'), ('received', '242580017.IB'), ('sent', '明天+0 对手做+1')):
            with self.subTest(text=text):
                outs, pre = run('pd', [('sent', Q), ('received', TK)])
                born = [(d['deal_id'], dict(d['fields'])) for d in pre['deals']]
                outs, st = run('pd', [('sent', Q), ('received', TK), (side, text)])
                r = outs[-1]
                self.assertIn('DEAL_LOCKED', r['message_analysis'].get('gate_reasons') or [])
                self.assertEqual(len(st['inquiries']), 1, '不新开询价')
                self.assertEqual([(d['deal_id'], d['fields']) for d in st['deals']], born, '原成交字段不变')
                self.assertEqual(r.get('deal_results') or [], [])


# ---------------------------------------------------------------------------
# 3. 我方方向冲突
# ---------------------------------------------------------------------------
CONFLICT_WORDS = {'bid': ('给你', '出给你', 'gvn', '量可以给你'), 'ofr': ('给我', '要了', '拿', '点', '收了', 'tkn')}
CONSISTENT_WORDS = {'bid': ('给我', '要了', '拿', '点', '收了', 'tkn'), 'ofr': ('给你', '出给你', 'gvn')}


def _base(direction):
    return [('sent', f'102580580.IB 25滹沱新投MTN002B 2.70 {direction} 2000'), ('received', '2.71 2000')]


class OurDirectionConflictTests(unittest.TestCase):
    def test_conflicting_words_do_not_confirm(self):
        for d, words in CONFLICT_WORDS.items():
            for w in words:
                with self.subTest(direction=d, word=w):
                    outs, st = run('odc', _base(d) + [('sent', w)])
                    r = outs[-1]
                    self.assertEqual(r['processing_status'], 'needs_clarification')
                    self.assertIn('OUR_DIRECTION_CONFLICT', [i.get('code') for i in r.get('issues') or []])
                    inq = st['inquiries'][0]
                    self.assertNotEqual(inq['status'], 'matched')
                    self.assertEqual(inq['fields']['our_direction'], d, '方向不变')
                    self.assertEqual(r.get('deal_results') or [], [])

    def test_ack_after_conflict_does_not_confirm(self):
        for d, words in CONFLICT_WORDS.items():
            for w in words:
                for ack in ('好', '可以', 'OK', '1'):
                    with self.subTest(direction=d, word=w, ack=ack):
                        _, st = run('odc2', _base(d) + [('sent', w), ('received', ack)])
                        self.assertNotEqual(st['inquiries'][0]['status'], 'matched')
                        self.assertEqual(st['inquiries'][0]['fields']['our_direction'], d)

    def test_consistent_words_confirm(self):
        for d, words in CONSISTENT_WORDS.items():
            for w in words:
                with self.subTest(direction=d, word=w):
                    outs, st = run('odc3', _base(d) + [('sent', w)])
                    self.assertEqual(st['inquiries'][0]['status'], 'matched')
                    self.assertNotIn('OUR_DIRECTION_CONFLICT', [i.get('code') for i in outs[-1].get('issues') or []])
                    self.assertEqual(outs[-1]['processing_status'], 'ok')

    def test_inquiry_newly_created_from_market_has_no_conflict(self):
        book = ('139D+2Y    25石交02    258399.SH    私募债    1.81*  -- / 1.79(*,行权)  7000    AA    票面:2.13    '
                '中债估值:1.8199/2.1312    河北 【国利】')
        for w, d in (('给你', 'ofr'), ('gvn', 'ofr'), ('给我', 'bid'), ('拿', 'bid')):
            with self.subTest(word=w):
                outs, st = run('odc4', [('received', book), ('sent', w)])
                self.assertNotIn('OUR_DIRECTION_CONFLICT', [i.get('code') for i in outs[-1].get('issues') or []])
                self.assertEqual([(i['status'], i['fields']['our_direction']) for i in st['inquiries']], [('matched', d)])


# ---------------------------------------------------------------------------
# 4. OCR 连续 O/l
# ---------------------------------------------------------------------------
class OcrConsecutiveLetterDigitTests(unittest.TestCase):
    SHOULD = {'5OOO万': '5000万', '1OO0': '1000', '2.O5O': '2.050', '2OOOkw': '2000kw', '3O%': '30%', '1O,OOO': '10,000',
              '量5OOO': '量5000', '1l00': '1100', '出7天 2.35 5OOO万': '出7天 2.35 5000万'}
    SHOULD_NOT = ('25国开O1', 'MTN001', 'TOP5O', '1lot', '102483880.IB', 'O.5', 'OFR 2.35', 'BOND5O1')

    def test_replaced(self):
        for raw, expect in self.SHOULD.items():
            with self.subTest(raw=raw):
                norm, reps = normalize_ocr_text(raw)
                self.assertEqual(norm, expect)
                for r in reps:
                    self.assertEqual(raw[r['start']:r['end']], r['original'])
                    self.assertEqual(r['end'] - r['start'], 1)
                    self.assertIn(r['original'], ('O', 'o', 'l', 'I'))

    def test_not_replaced(self):
        for raw in self.SHOULD_NOT:
            with self.subTest(raw=raw):
                self.assertEqual(normalize_ocr_text(raw), (raw, []))


if __name__ == '__main__':
    unittest.main()
