"""多档资金报价的真实离线工作流与测试台回归，协议数据全部为合成。"""
from copy import deepcopy
from unittest import TestCase

from huaxia.money_fields import MONEY_DOMAIN
from huaxia.tester_batch import MoneyWorkflowParser, _LocalDslClient
from scripts.spot_eval.fields import message


class TargetTests(TestCase):
    offer = '出隔夜 1e 1.4 出7D 2e 1.5'

    @classmethod
    def setUpClass(cls):
        cls.client = _LocalDslClient(MONEY_DOMAIN)

    def setUp(self):
        self.parser = MoneyWorkflowParser(self.client)
        self.ids = []
        self.state = {}

    def turn(self, text, *, sent=True, reply=None, target=None, ordinal=None, **overrides):
        seq = len(self.ids) + 1
        mid = f'm{seq}'
        msg = message(mid, 'conversation', '我方' if sent else '对方', '我方', '对方',
                      'sent' if sent else 'received', f'2026-12-01T11:05:{seq:02d}+08:00', text, seq)
        if reply is not None:
            msg['reply_to_message_id'] = reply
        if target is not None:
            msg['target_quote_id'] = target
        if ordinal is not None:
            msg['target_ordinal'] = ordinal
        msg.update(overrides)
        rows, _ = self.parser(msg)
        self.state = next(iter(self.parser.sessions.values()))[0]
        self.ids.append(mid)
        return rows

    def open_two(self, sent=True):
        rows = self.turn(self.offer, sent=sent)
        self.assertEqual(len(rows), 2)
        self.assertEqual([row['intent'] for row in rows], ['询价', '询价'])
        self.assertEqual([row['tenor'] for row in rows], ['1D', '7D'])
        self.assertEqual([row['our_direction'] for row in rows], ['出' if sent else '借'] * 2)
        prefix = 'our_' if sent else 'counter_'
        self.assertEqual([row[prefix + 'amount'] for row in rows], [10000, 20000])
        self.assertEqual([row[prefix + 'rate'] for row in rows], [1.4, 1.5])
        self.assertFalse(self.state['deals'])
        ids = [x['quote_id'] for x in self.state['quotes']]
        self.assertEqual(len(set(ids)), 2)
        return ids

    def accept(self):
        self.open_two()
        self.turn('7D这笔借1e', sent=False)
        self.turn('隔夜那笔借8000万', sent=False)
        self.assertEqual([i['fields']['tenor'] for i in self.state['inquiries']], ['7D', '1D'])

    def test_both_directions_and_explicit_target_are_preserved(self):
        first, second = self.open_two(sent=False)
        old = deepcopy(self.state)
        rows = self.turn('7D改为3e', reply='m1', target=second, sent=False)
        self.assertEqual([i['fields']['amount_wan'] for i in self.state['quotes']], [10000, 30000])
        self.assertEqual(self.state['message_quote_links']['m2'], [second])
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['counter_amount'], 30000)
        self.assertTrue(rows[0].get('_risk'))
        self.assertEqual(old['quotes'][1]['fields']['amount_wan'], 20000)
        self.assertEqual(self.state['quotes'][0]['quote_id'], first)
        self.assertFalse(self.state['deals'])

    def test_text_ordinals_and_tenor_select_the_original_quote(self):
        for selector, ix in (('第一笔', 0), ('前者', 0), ('后者', 1), ('后一笔', 1), ('第2笔', 1),
                             ('隔夜那档', 0), ('7天这档', 1), ('1.4那笔', 0)):
            with self.subTest(ix=ix):
                self.setUp()
                ids = self.open_two()
                self.turn(selector + '改为3e')
                self.assertEqual(self.state['message_quote_links'].get('m2'), [ids[ix]])
                self.assertEqual([q['fields']['amount_wan'] for q in self.state['quotes']],
                                 [30000, 20000] if ix == 0 else [10000, 30000])

    def test_quote_id_conflict_bad_slot_or_unresolved_parent_never_changes_fields(self):
        for raw, opts in (('隔夜改为3e', {'target':1}), ('第一笔7天改为3e', {}),
                          ('改为3e', {'reply':'m1', 'ordinal':3}), ('改为3e', {'reply':'unknown'}),
                          ('改为3e', {'reply':'m1'}), ('改为3e', {'reply':'m1','reference_conversation_id':'else'})):
            with self.subTest(n=len(opts)):
                self.setUp()
                ids = self.open_two()
                if 'target' in opts:
                    opts['target'] = ids[opts['target']]
                rows = self.turn(raw, **opts)
                self.assertEqual([q['fields']['amount_wan'] for q in self.state['quotes']], [10000, 20000])
                self.assertFalse(self.state['deals'])
                self.assertFalse(any(x.get('deal_amount') or x.get('our_amount') for x in rows))
                self.assertTrue(any(x.get('_risk') for x in rows))

    def test_single_reference_applying_to_a_multiquote_is_not_a_whole_offer(self):
        self.open_two()
        rows = self.turn('改为3e', reply='m1', ordinal=2)
        self.assertEqual([(r['tenor'], r['our_amount']) for r in rows], [('7D', 30000)])
        self.assertFalse(self.state['deals'])

    def test_7d_request_binds_the_rate_of_the_same_leg(self):
        self.open_two()
        rows = self.turn('7D我要1e', sent=False)
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]['tenor'], rows[0]['our_direction'], rows[0]['our_rate'], rows[0]['counter_amount']),
                         ('7D', '出', 1.5, 10000))
        self.assertFalse(self.state['deals'])

    def test_ordinal_remains_in_source_order_after_taking_7d(self):
        q1, _ = self.open_two()
        self.turn('7D这笔借1e', sent=False)
        self.turn('第一笔改为3e')
        self.assertEqual(self.state['message_quote_links']['m3'], [q1])
        self.assertEqual(self.state['inquiries'][0]['fields']['amount_wan'], 10000)
        self.assertFalse(self.state['deals'])

    def test_ordinal_and_reference_follow_accepted_leg_after_reverse_order(self):
        self.accept()
        self.turn('第一笔成交')
        self.assertEqual([d['fields']['tenor'] for d in self.state['deals']], ['1D'])

    def test_no_implicit_deal_for_ambiguous_or_foreign_target(self):
        for selection in ('invalid', 'group', 'explicit', 'mismatch'):
            with self.subTest(kind=selection):
                self.setUp()
                q1, q2 = self.open_two()
                self.turn('7D这笔借1e', sent=False)
                args = {'invalid': {'reply':'missing'}, 'group': {'reply':'m1'}, 'explicit': {'target': q1},
                        'mismatch': {'reply':'m2', 'target': q1}}[selection]
                self.turn('成交', **args)
                self.assertFalse(self.state['deals'])
                self.turn('好', sent=False)
                self.assertFalse(self.state['deals'])

    def test_ack_respects_reply_and_does_not_create_an_extra_deal(self):
        for intent in ('成交', '要了'):
            with self.subTest(oral=intent == '成交'):
                self.setUp()
                self.accept()
                self.turn(intent, reply='m2')
                self.assertEqual(self.state['last_content'].get('inquiry_id'),
                                 self.state['inquiries'][0]['inquiry_id'])
                self.turn('好', sent=False)
                self.assertEqual([(d['fields']['tenor'], d['fields']['amount_wan']) for d in self.state['deals']],
                                 [('7D', 10000)])

    def test_non_binding_ack_and_questions_do_not_create_deals(self):
        self.accept()
        self.turn('第一笔要了')
        self.turn('价格OK', sent=False)
        self.assertFalse(self.state['deals'])
        self.turn('不要了', reply='m3')
        self.turn('好', sent=False)
        self.assertFalse(self.state['deals'])

    def test_ambiguous_same_tenor_needs_quote_identity(self):
        self.turn('出7D 1e 1.4 出7D 2e 1.5')
        rows = self.turn('7D改为3e')
        self.assertFalse(any(x.get('our_amount') for x in rows))
        self.assertFalse(self.state['deals'])


    def test_last_single_reoffer_replaces_tenor_but_original_reference_still_holds(self):
        self.open_two()
        self.turn('出7D 2e 1.62')
        rows = self.turn('7D借8800万', sent=False)
        self.assertEqual([(r['our_rate'], r['counter_amount']) for r in rows], [(1.62, 8800)])
        self.turn('成交')
        self.assertEqual([d['fields']['rate_pct'] for d in self.state['deals']], [1.62])

    def test_later_group_does_not_hide_unrelated_tenor_or_explicit_group(self):
        q1, q2 = self.open_two()
        self.turn('出14D 1e 1.81 出21D 2e 1.82')
        rows = self.turn('7D我要9200万', sent=False)
        self.assertEqual([(r['our_rate'], r['counter_amount']) for r in rows], [(1.5, 9200)])
        self.turn('第一笔改为3e', target=q1)
        self.assertEqual(self.state['message_quote_links']['m4'], [q1])

    def test_new_tenor_is_not_a_reference(self):
        for side in (False, True):
            with self.subTest(sent=side):
                self.setUp()
                self.open_two()
                rows = self.turn('出14D 2200万', sent=side)
                self.assertEqual([r['tenor'] for r in rows], ['14D'])
                self.assertEqual(rows[0]['our_amount' if side else 'counter_amount'], 2200)
                self.assertFalse(rows[0].get('_risk'))

    def test_reference_on_ack_checks_missing_conflicting_and_invalid_ids(self):
        for opts in [dict(reply='m50'),dict(reply='m1',ordinal=99),dict(reply='m3'),
                     dict(reply_snapshot={'message_id':'m3'}),dict(reply='m2',reply_snapshot={'message_id':'m3'})]:
            with self.subTest(kind=len(opts)):
                self.setUp()
                self.accept()
                self.turn('要了', reply='m2')
                self.turn('好',sent=False,**opts)
                self.assertFalse(self.state['deals'])

    def test_reference_snapshot_is_scoped_and_follows_picked_inquiry(self):
        self.accept()
        self.turn('要了',reply_snapshot={'message_id':'m2'})
        self.turn('好',sent=False)
        self.assertEqual([d['fields']['tenor'] for d in self.state['deals']], ['7D'])

    def test_no_phantom_inquiry_on_direct_tenor_or_ordinal_confirmation(self):
        for text in ['7D成交','第二笔7D成交','7D要了','1.5那笔成交']:
            with self.subTest(n=len(text)):
                self.setUp()
                self.accept()
                self.turn(text)
                self.turn('好',sent=False)
                self.assertEqual([d['fields']['tenor'] for d in self.state['deals']], ['7D'])
                self.assertEqual(len(self.state['inquiries']),2)

    def test_no_early_deal_on_ambiguous_ack(self):
        self.accept()
        self.turn('要了',reply='m1')
        self.turn('好',sent=False)
        self.assertFalse(self.state['deals'])

    def test_explicit_keep_clause_is_skipped(self):
        self.accept()
        self.turn('第一笔改为6900万，第二笔不变')
        quantities = {i['fields']['tenor']: i['fields']['amount_wan'] for i in self.state['inquiries']}
        self.assertEqual(quantities, {'1D':6900, '7D':10000})

    def test_mixed_sides_use_direction_of_the_referenced_leg(self):
        self.turn('出隔夜 1.2e 1.37 借7D 2.4e 1.53')
        rows = self.turn('第二笔我出8900万', sent=False)
        self.assertEqual([r['our_direction'] for r in rows],['借'])
        self.assertEqual(rows[0]['our_rate'],1.53)
        self.assertEqual(rows[0]['counter_amount'],8900)

    def test_an_explicit_ordinal_confirmation_clears_only_the_resolution_error(self):
        self.accept()
        m=message('m4','conversation','我方','我方','对方','sent','2026-12-01T11:05:04+08:00','成交',4)
        result,_=self.client.parse(dict(m,reply_to_message_id='m1',target_ordinal=2), state=self.state,history=[])
        self.assertEqual(result['processing_status'],'ok')
        self.assertNotIn('TARGET_AMBIGUOUS',[c.get('code') for c in result.get('issues',[])])
